"""Flink 실행 환경과 Consumer Job 연결: 클러스터가 준비되면 Job을 제출한다.

docker-compose-flink.yml 의 job-submitter 서비스가 실행한다. 직접 실행해도 된다.
    docker compose -f docker-compose-flink.yml run --rm job-submitter

- 뉴스·이벤트 흐름을 서로 다른 Job으로 제출한다 → 한쪽을 취소·재시작해도 다른 쪽은 계속 돈다.
- 같은 이름의 Job이 이미 실행 중이면 다시 제출하지 않는다 (compose up 반복 실행에 안전).
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

JOB_FILE = Path(__file__).resolve().parent / "flink_job.py"
JOB_NAMES = {"news": "news-article-pipeline", "events": "user-event-pipeline"}
ACTIVE_STATES = {"INITIALIZING", "CREATED", "RUNNING", "RESTARTING", "FAILING", "RECONCILING"}


def log(message: str) -> None:
    print(f"[job-submitter] {message}", flush=True)


def rest(address: str, path: str) -> dict:
    with urllib.request.urlopen(f"http://{address}{path}", timeout=5) as response:
        return json.loads(response.read().decode("utf-8"))


def wait_for_cluster(address: str, timeout: float) -> bool:
    """JobManager REST가 응답하고 TaskManager 슬롯이 하나 이상 등록될 때까지 기다린다."""
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        try:
            overview = rest(address, "/overview")
            if overview.get("slots-total", 0) > 0:
                log(f"Flink 준비 완료 taskmanagers={overview.get('taskmanagers')} "
                    f"slots={overview.get('slots-total')} version={overview.get('flink-version')}")
                return True
            last = "TaskManager 슬롯 대기 중"
        except (urllib.error.URLError, OSError, ValueError) as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(3)
    log(f"Flink 클러스터 대기 시간 초과: {last}")
    return False


def wait_for_port(label: str, endpoint: str, timeout: float) -> bool:
    host, _, port = endpoint.rpartition(":")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, int(port)), timeout=3):
                log(f"{label} 연결 확인 {endpoint}")
                return True
        except (OSError, ValueError):
            time.sleep(3)
    log(f"경고: {label}({endpoint})에 연결할 수 없습니다. Job은 제출하며, Flink가 재시작하면서 계속 재연결합니다.")
    return False


def active_jobs(address: str) -> dict[str, str]:
    jobs = rest(address, "/jobs/overview").get("jobs", [])
    return {job["name"]: job["state"] for job in jobs if job.get("state") in ACTIVE_STATES}


def main() -> int:
    address = os.getenv("FLINK_JOBMANAGER", "jobmanager:8081")
    pipelines = [name.strip() for name in os.getenv("SUBMIT_PIPELINES", "news,events").split(",")
                 if name.strip()]
    unknown = [name for name in pipelines if name not in JOB_NAMES]
    if unknown:
        log(f"SUBMIT_PIPELINES 값 오류: {unknown} (허용: {', '.join(JOB_NAMES)})")
        return 2
    if not wait_for_cluster(address, float(os.getenv("SUBMIT_WAIT_SECONDS", "180"))):
        return 1
    wait = float(os.getenv("SUBMIT_DEPENDENCY_WAIT_SECONDS", "120"))
    wait_for_port("Kafka", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092").split(",")[0], wait)
    wait_for_port("PostgreSQL", f"{os.getenv('POSTGRES_HOST', 'postgres')}:"
                                f"{os.getenv('POSTGRES_PORT', '5432')}", wait)

    running = active_jobs(address)
    failed: set[str] = set()
    for pipeline in pipelines:
        name = JOB_NAMES[pipeline]
        if name in running:
            log(f"{name}: 이미 실행 중({running[name]}) → 제출 생략")
            continue
        log(f"{name}: 제출")
        # 흐름 이름은 인자와 환경변수 양쪽으로 전달한다 (flink_job.py 는 둘 다 읽는다).
        command = ["flink", "run", "-d", "-m", address, "-py", str(JOB_FILE),
                   "--pipeline", pipeline]
        result = subprocess.run(command, env={**os.environ, "PIPELINE": pipeline},
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        print(result.stdout.rstrip(), flush=True)
        if result.returncode != 0:
            log(f"{name}: 제출 실패 (exit={result.returncode})")
            failed.add(name)

    deadline = time.monotonic() + 90
    wanted = {JOB_NAMES[pipeline] for pipeline in pipelines}
    states: dict[str, str] = {}
    while time.monotonic() < deadline:
        states = active_jobs(address)
        if all(states.get(name) == "RUNNING" for name in wanted - failed):
            break
        time.sleep(3)
    for name in sorted(wanted):
        log(f"{name}: {states.get(name, '없음')}")
    if failed or any(states.get(name) != "RUNNING" for name in wanted):
        log("일부 Job이 RUNNING 상태가 아닙니다. Flink UI(8081)와 jobmanager/taskmanager 로그를 확인하세요.")
        return 1
    log("모든 Job이 RUNNING 상태입니다.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
