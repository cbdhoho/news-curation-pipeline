"""결과 저장 (F804): 임시 경로에서 만든 결과를 최종 경로에 반영하고 재실행 정책을 적용한다.

저장소는 파일시스템이다.
    <root>/daily/dt=YYYY-MM-DD/        일간 결과 (metrics.json, *.csv, daily_report_YYYYMMDD.pdf)
    <root>/comparison/dt=YYYY-MM-DD/   기간 비교 결과 (comparison.json, *.csv, period_comparison_YYYYMMDD.pdf)
    <root>/<kind>/_runs.jsonl          반영 이력 (추가만 함)
    <root>/_staging/...                임시 경로 (반영되면 사라짐)

재실행 정책: 같은 날짜를 다시 처리하면 최종 디렉터리를 통째로 교체한다(덮어쓰기).
    - 날짜마다 디렉터리가 하나뿐이므로 결과가 중복되지 않는다.
    - 임시 경로의 결과가 완성되고 검증을 통과한 뒤에만 교체하므로, 실패한 실행은 이전 결과를 건드리지 않는다.
    - 교체 전후의 metrics_hash 를 비교해 created / replaced_same / replaced_changed 로 이력에 남긴다.
"""
from __future__ import annotations

import csv
import json
import os
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import batch_common as bc

ACTION_CREATED = "created"
ACTION_REPLACED_SAME = "replaced_same"
ACTION_REPLACED_CHANGED = "replaced_changed"


# --------------------------------------------------------------------------- 파일 쓰기·읽기
def write_json(path: str | os.PathLike, payload: Any) -> None:
    Path(path).write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                          encoding="utf-8")


def read_json(path: str | os.PathLike) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_csv(path: str | os.PathLike, header: Sequence[str], rows: Iterable[Sequence[Any]]) -> None:
    """UTF-8, 줄바꿈 LF 고정. 운영체제와 무관하게 같은 내용이면 같은 바이트가 나온다."""
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def prepare_staging(path: str | os.PathLike) -> Path:
    """임시 디렉터리를 비운 상태로 준비한다. 같은 실행의 재시도가 남긴 파일을 지운다."""
    staging = Path(path)
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True, exist_ok=True)
    return staging


def load_daily_metrics(root: str | os.PathLike, target) -> dict | None:
    """반영된 일간 결과의 metrics.json. 없으면 None (그 날짜는 아직 처리되지 않음)."""
    path = bc.daily_dir(root, target) / bc.DAILY_METRICS_FILE
    if not path.is_file():
        return None
    return read_json(path)


# --------------------------------------------------------------------------- 반영
def _previous_hash(final_dir: Path, payload_file: str) -> str | None:
    path = final_dir / payload_file
    if not path.is_file():
        return None
    try:
        return read_json(path).get("metrics_hash")
    except (ValueError, OSError, AttributeError):
        return None  # 이전 결과가 깨져 있어도 새 결과로 교체할 수 있어야 한다


def publish(staging: str | os.PathLike, final: str | os.PathLike, *, payload_file: str,
            required_files: Sequence[str], run_id: str = "", extra: Mapping[str, Any] | None = None) -> dict:
    """임시 디렉터리를 최종 경로로 옮긴다. 반환값은 이력에 남긴 기록과 같다."""
    staging_dir, final_dir = Path(staging), Path(final)
    if not staging_dir.is_dir():
        raise FileNotFoundError(
            f"임시 결과가 없습니다: {staging_dir} (이미 반영됐거나 앞 단계가 실행되지 않았습니다. "
            "Spark 집계 작업부터 다시 실행하세요)")
    missing = [name for name in required_files if not (staging_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(f"임시 결과에 필요한 파일이 없습니다: {missing} ({staging_dir})")

    payload = read_json(staging_dir / payload_file)
    new_hash = payload.get("metrics_hash")
    files = {path.name: bc.file_sha256(path) for path in sorted(staging_dir.iterdir()) if path.is_file()}

    final_dir.parent.mkdir(parents=True, exist_ok=True)
    previous_hash = _previous_hash(final_dir, payload_file)
    backup: Path | None = None
    if final_dir.exists():
        backup = final_dir.with_name(f"{final_dir.name}.__old__{uuid.uuid4().hex[:8]}")
        os.replace(final_dir, backup)
    try:
        shutil.move(str(staging_dir), str(final_dir))
    except Exception:
        if backup is not None and not final_dir.exists():
            os.replace(backup, final_dir)  # 옮기지 못했으면 이전 결과를 되돌린다
        raise
    if backup is not None:
        shutil.rmtree(backup, ignore_errors=True)

    if backup is None:
        action = ACTION_CREATED
    elif previous_hash is not None and previous_hash == new_hash:
        action = ACTION_REPLACED_SAME
    else:
        action = ACTION_REPLACED_CHANGED

    record = {
        "published_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "report_type": payload.get("report_type"),
        "target_date": payload.get("target_date") or payload.get("base_date"),
        "status": payload.get("status"),
        "action": action,
        "metrics_hash": new_hash,
        "previous_metrics_hash": previous_hash,
        "run_id": run_id,
        "final_dir": str(final_dir),
        "files": files,
    }
    record.update(dict(extra or {}))
    append_run_log(final_dir.parent / bc.RUN_LOG_FILE, record)
    _remove_empty_parents(staging_dir.parent)
    return record


def append_run_log(path: str | os.PathLike, record: Mapping[str, Any]) -> None:
    with open(path, "a", encoding="utf-8", newline="") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")


def read_run_log(path: str | os.PathLike) -> list[dict]:
    log_path = Path(path)
    if not log_path.is_file():
        return []
    return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _remove_empty_parents(path: Path) -> None:
    """반영 후 비어 있는 임시 상위 디렉터리(dt=…, 종류, _staging)를 정리한다.

    경로에 _staging 이 없으면(직접 지정한 임시 경로) 아무것도 지우지 않고, 비어 있지 않은 디렉터리는 그대로 둔다.
    """
    if "_staging" not in path.parts:
        return
    current = path
    while True:
        try:
            current.rmdir()
        except OSError:
            return
        if current.name == "_staging":
            return
        current = current.parent
