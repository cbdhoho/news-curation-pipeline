"""7회차 통합 검증: Kafka → Flink → PostgreSQL 흐름을 실제로 실행하고 증빙을 남긴다 (F705).

    python scripts/verify_stream.py              # Docker 기동 → 전송 → 처리 확인 → 증빙 저장
    python scripts/verify_stream.py --no-docker  # 이미 떠 있는 환경을 그대로 검증
    python scripts/verify_stream.py --skip-live  # 실제 RSS 전송 단계 생략 (오프라인)
    python scripts/verify_stream.py --unit-only  # 단위 테스트만

검증 내용 (모두 실제 토픽 메시지·Flink 로그·SQL 조회 결과를 근거로 판정)
  1. 정상 메시지 3건 → DB에 3행, 카테고리·키워드·임베딩이 채워짐          (F701·F702·F703·F704)
  2. 같은 메시지 반복 → 행 수 그대로, seen_count 만 증가                      (F704 중복 방지)
  3. 내용이 바뀐 메시지 → 행 수 그대로, 제목·updated_at 갱신                  (F704 갱신 정책)
  4. 깨진 JSON·구조 불일치·형식 오류 → stream_error 에 분리 기록, 이후 정상 메시지는 계속 처리 (F702·F703)
  5. 토픽 메시지의 필수 필드와 시각 형식                                       (F701)
  6. 사용자 이벤트 토픽: 저장·중복 무시·오류 분리, 뉴스 Job과 독립 실행        (F706)
  7. 실제 RSS 수집분이 Flink를 거쳐 DB에 도달                                  (F705)

검증용 데이터는 실행마다 다른 URL(https://example.com/verify/<실행 ID>/...)을 쓰고,
끝나면 DB에서 지운다(--keep-data 로 유지). 실패한 단계가 있으면 PASS 로 기록하지 않는다.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
import urllib.request
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
EVIDENCE = ROOT / "docs" / "verification_stream"
PYTHON = sys.executable
COMPOSE = {"postgres": "docker-compose-postgres.yml", "kafka": "docker-compose-kafka.yml",
           "flink": "docker-compose-flink.yml"}
JOB_NAMES = ("news-article-pipeline", "user-event-pipeline")
ISO_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$")


# --------------------------------------------------------------------------- 공통 도구

def run(args: list[str], *, timeout: int = 300) -> tuple[bool, str]:
    try:
        result = subprocess.run(args, cwd=ROOT, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, encoding="utf-8", errors="replace",
                                timeout=timeout, check=False)
        return result.returncode == 0, f'$ {" ".join(args)}\nexit={result.returncode}\n{result.stdout}'
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, f'$ {" ".join(args)}\nERROR {type(exc).__name__}: {exc}\n'


def save(name: str, content: str) -> None:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    (EVIDENCE / name).write_text(content.rstrip() + "\n", encoding="utf-8")


def say(message: str) -> None:
    print(message, flush=True)


def create_env_if_missing() -> str:
    env = ROOT / ".env"
    if env.exists():
        return "기존 .env 사용(내용 변경 없음)"
    template = (ROOT / ".env.example").read_text(encoding="utf-8")
    env.write_text(template.replace("change-this-local-password", secrets.token_urlsafe(27)),
                   encoding="utf-8")
    return "새 .env 생성(무작위 DB 비밀번호, Git 제외)"


def wait_until(check, timeout: float, interval: float = 2.0, errors: list | None = None):
    """check() 가 참 값을 돌려줄 때까지 기다린다. 마지막 값을 돌려준다.

    errors 리스트를 주면 끝까지 실패했을 때 마지막 예외 메시지를 담아 준다(실패 사유 보고용).
    """
    deadline = time.monotonic() + timeout
    value = None
    while True:
        try:
            value = check()
        except Exception as exc:
            value = None
            last_error = " ".join(f"{type(exc).__name__}: {exc}".split())
        else:
            last_error = None
        if value:
            return value
        if time.monotonic() >= deadline:
            if errors is not None and last_error:
                errors.append(last_error)
            return value if last_error is None else None
        time.sleep(interval)


class Checks:
    """판정 결과 모음. 하나라도 실패하면 전체 FAIL."""

    def __init__(self):
        self.items: list[dict] = []

    def add(self, requirement: str, name: str, ok: bool, detail: str = "") -> bool:
        self.items.append({"requirement": requirement, "check": name,
                           "result": "PASS" if ok else "FAIL", "detail": str(detail)[:500]})
        say(f"  [{'PASS' if ok else 'FAIL'}] {requirement} {name}" + (f" - {detail}" if detail and not ok else ""))
        return ok

    @property
    def passed(self) -> bool:
        return bool(self.items) and all(item["result"] == "PASS" for item in self.items)


# --------------------------------------------------------------------------- DB · Flink · Kafka 접근

def db_connect():
    from producer.repository import get_connection
    return get_connection()


def query(sql: str, params=()) -> list[tuple]:
    conn = db_connect()
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall()
    finally:
        conn.close()


def execute(sql: str, params=()) -> int:
    conn = db_connect()
    try:
        with conn, conn.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.rowcount
    finally:
        conn.close()


def sync_db_password() -> tuple[bool, str]:
    """기존 DB 볼륨에 남아 있는 사용자 비밀번호를 .env 의 값으로 맞춘다.

    PostgreSQL 볼륨은 처음 만들 때의 비밀번호를 계속 쓴다. 이후 .env 를 새로 만들면 값이
    달라져 접속이 거부된다. 컨테이너 내부 접속은 비밀번호를 묻지 않으므로 거기서 바꾼다.
    데이터는 건드리지 않는다. 비밀번호는 명령줄이 아니라 표준 입력으로 전달한다.
    """
    user = os.getenv("POSTGRES_USER", "newsuser")
    database = os.getenv("POSTGRES_DB", "news")
    password = os.getenv("POSTGRES_PASSWORD", "")
    if not password:
        return False, "POSTGRES_PASSWORD 가 비어 있음"
    statement = "ALTER USER \"{}\" WITH PASSWORD '{}';\n".format(
        user.replace('"', '""'), password.replace("'", "''"))
    command = ["docker", "compose", "-f", COMPOSE["postgres"], "exec", "-T", "postgres",
               "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", database]
    output = ""
    for _ in range(20):  # 컨테이너가 막 떴으면 접속을 받을 때까지 잠시 기다린다
        try:
            result = subprocess.run(command, cwd=ROOT, input=statement, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    encoding="utf-8", errors="replace", timeout=60, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return False, f"{type(exc).__name__}: {exc}"
        output = " ".join(result.stdout.replace(password, "***").split())[-300:]
        if result.returncode == 0:
            return True, output
        time.sleep(3)
    return False, output


def flink_jobs(port: int) -> dict[str, str]:
    with urllib.request.urlopen(f"http://localhost:{port}/jobs/overview", timeout=5) as response:
        jobs = json.loads(response.read().decode("utf-8")).get("jobs", [])
    states: dict[str, str] = {}
    for job in sorted(jobs, key=lambda item: item.get("start-time", 0)):
        if job.get("state") not in ("CANCELED", "FINISHED", "FAILED") or job["name"] not in states:
            states[job["name"]] = job.get("state", "?")
    return states


def jobs_running(port: int) -> bool:
    states = flink_jobs(port)
    return all(states.get(name) == "RUNNING" for name in JOB_NAMES)


def sample_topic(servers: str, topic: str, last_n: int = 300) -> list[dict]:
    """토픽의 파티션별 마지막 last_n 건을 읽어 온다 (오프셋을 커밋하지 않는 읽기 전용 조회)."""
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=[s.strip() for s in servers.split(",")],
                             group_id=None, enable_auto_commit=False,
                             consumer_timeout_ms=5000, client_id="verify-stream")
    try:
        partitions = consumer.partitions_for_topic(topic) or set()
        targets = [TopicPartition(topic, partition) for partition in sorted(partitions)]
        if not targets:
            return []
        consumer.assign(targets)
        begin, end = consumer.beginning_offsets(targets), consumer.end_offsets(targets)
        remaining = 0
        for target in targets:
            start = max(begin[target], end[target] - last_n)
            consumer.seek(target, start)
            remaining += end[target] - start
        records = []
        if remaining:
            for record in consumer:
                records.append({"partition": record.partition, "offset": record.offset,
                                "key": record.key.decode("utf-8", "replace") if record.key else None,
                                "value": record.value.decode("utf-8", "replace")})
                if len(records) >= remaining:
                    break
        return records
    finally:
        consumer.close()


# --------------------------------------------------------------------------- 검증용 메시지

def scenario_article(run_id: str, number: int, collected_at: datetime, *, title: str,
                     content: str, category: str = "기술"):
    from producer.rss import Article
    return Article(title=title, content=content, writer="검증 기자",
                   published_at=collected_at - timedelta(hours=1), source="스트림 검증",
                   category=category,
                   url=f"https://example.com/verify/{run_id}/{number}", collected_at=collected_at)


def send_articles(sink, topic: str, articles) -> tuple[int, list[str]]:
    from producer.messages import article_to_message, check_message, encode_key, encode_value
    handles = []
    for item in articles:
        message = article_to_message(item)
        check_message(message)
        handles.append(sink.send(topic, encode_key(message), encode_value(message)))
    return sink.finish(handles)


def send_raw(sink, topic: str, lines: list[str]) -> tuple[int, list[str]]:
    return sink.finish([sink.send(topic, None, line.encode("utf-8")) for line in lines])


def article_rows(run_id: str) -> list[dict]:
    rows = query(
        """SELECT url, title, category, keywords::text, vector_dims(embedding), embedding_model,
                  enrich_status, seen_count, collected_at, last_seen_at, updated_at,
                  processed_at IS NOT NULL, article_id
             FROM news_article WHERE url LIKE %s ORDER BY url""",
        (f"https://example.com/verify/{run_id}/%",))
    keys = ("url", "title", "category", "keywords", "embedding_dims", "embedding_model",
            "enrich_status", "seen_count", "collected_at", "last_seen_at", "updated_at",
            "processed", "article_id")
    return [dict(zip(keys, row)) for row in rows]


def error_rows(topic: str, run_id: str) -> list[tuple]:
    return query("""SELECT stage, error_code, seen_count, LEFT(error_message, 120)
                      FROM stream_error WHERE topic = %s AND raw_payload LIKE %s
                     ORDER BY id""", (topic, f"%{run_id}%"))


# --------------------------------------------------------------------------- 단계

def start_docker(steps: dict, checks: Checks, build_timeout: int) -> bool:
    log = []
    if not shutil.which("docker"):
        checks.add("F705", "Docker 실행 환경", False, "docker 명령을 찾을 수 없음 (Docker Desktop 설치·실행 필요)")
        return False
    network = os.getenv("DOCKER_NETWORK", "de_net")
    exists, output = run(["docker", "network", "inspect", network], timeout=60)
    if not exists:
        created, output = run(["docker", "network", "create", network], timeout=60)
        log.append(output)
        if not created:
            save("03_docker_up.txt", "\n".join(log))
            checks.add("F705", "Docker 네트워크", False, f"{network} 생성 실패")
            return False
    else:
        log.append(f"$ docker network inspect {network}\nexit=0 (이미 존재)")
    ok = True
    for name, extra, limit in (("postgres", ["postgres"], 300), ("kafka", [], 600),
                               ("flink", ["--build"], build_timeout)):
        say(f"  docker compose up: {name} ...")
        started, output = run(["docker", "compose", "-f", COMPOSE[name], "up", "-d", *extra],
                              timeout=limit)
        log.append(output[-6000:])
        steps[f"compose up ({name})"] = "PASS" if started else "FAIL"
        ok = ok and started
        if not started:
            break
    save("03_docker_up.txt", "\n\n".join(log))
    if not checks.add("F705", "Kafka·Flink·PostgreSQL 컨테이너 기동", ok, "03_docker_up.txt 확인"):
        return False
    return True


def wait_services(checks: Checks, flink_port: int, servers: str, topics: list[str],
                  timeout: float) -> bool:
    def db_ready():
        conn = db_connect()
        conn.close()
        return True

    errors: list[str] = []
    connected = bool(wait_until(db_ready, 90, errors=errors))
    detail = errors[-1] if errors else ""
    if "password authentication failed" in detail:
        detail += (" → 기존 DB 볼륨의 비밀번호와 .env 의 POSTGRES_PASSWORD 가 다릅니다. "
                   "`python scripts/verify_stream.py --sync-db-password` 로 맞추거나 "
                   ".env 에 예전 비밀번호를 넣으세요.")
    ok = checks.add("F705", "PostgreSQL 접속", connected, detail)

    def topics_ready():
        from producer.kafka_io import KafkaSink
        sink = KafkaSink(servers=servers, client_id="verify-stream")
        try:
            return all(sink._producer.partitions_for(topic) for topic in topics)
        finally:
            sink.close()

    errors = []
    reachable = bool(wait_until(topics_ready, 120, 5, errors=errors))
    ok = checks.add("F705", f"Kafka 접속 및 토픽 존재 {topics}", reachable,
                    errors[-1] if errors else "") and ok
    running = bool(wait_until(lambda: jobs_running(flink_port), timeout, 5))
    states = {}
    try:
        states = flink_jobs(flink_port)
    except Exception as exc:
        states = {"error": f"{type(exc).__name__}: {exc}"}
    save("04_flink_jobs.json", json.dumps(states, ensure_ascii=False, indent=2))
    return checks.add("F705", "Flink Job 2개 RUNNING (뉴스·이벤트)", running, states) and ok


def verify_news(checks: Checks, sink, topic: str, run_id: str, timeout: float) -> bool:
    """뉴스 흐름 검증. 첫 메시지가 DB에 도달하지 않으면 나머지를 생략하고 False 를 돌려준다."""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    originals = [
        scenario_article(run_id, 1, now, title=f"AI 반도체 수출 사상 최대 {run_id}",
                         content="<p>인공지능 반도체 수출이 사상 최대를 기록했다.</p> 정부는 투자를 확대한다."),
        scenario_article(run_id, 2, now, title=f"Parliament debates new election law {run_id}",
                         content="The government and opposition MPs debated a new election law.",
                         category="미분류"),
        scenario_article(run_id, 3, now, title=f"프로야구 한국시리즈 우승 {run_id}",
                         content="감독과 선수들이 리그 우승을 차지했다.", category="스포츠"),
    ]

    # 1. 정상 메시지
    delivered, errors = send_articles(sink, topic, originals)
    checks.add("F701", "공통 JSON 3건을 토픽에 전송", delivered == 3 and not errors, errors)
    rows = wait_until(lambda: (lambda r: r if len(r) == 3 else None)(article_rows(run_id)), timeout)
    rows = rows or article_rows(run_id)
    if not checks.add("F702", "Flink가 새 메시지를 수신해 DB까지 전달 (3행)", len(rows) == 3,
                      f"rows={len(rows)} (제한 {timeout}초). Flink Job 상태와 taskmanager 로그 확인"):
        checks.add("F703·F704", "가공·중복·갱신·오류 분리 검증", False, "첫 메시지가 도달하지 않아 생략")
        return False
    complete = bool(rows) and all(
        row["category"] and row["keywords"].startswith("[") and row["embedding_dims"] == 1536
        and row["enrich_status"] in ("gms", "fallback") and row["processed"]
        and len(row["article_id"]) == 64 for row in rows)
    checks.add("F703", "카테고리·키워드·임베딩(1536차원)·식별값 저장", complete,
               [{k: row[k] for k in ("category", "keywords", "embedding_dims", "enrich_status")}
                for row in rows])
    cleaned = bool(rows) and "<p>" not in query(
        "SELECT content FROM news_article WHERE url = %s", (originals[0].url,))[0][0]
    checks.add("F703", "본문 정제 (HTML 태그 제거)", cleaned)

    # 2. 반복 입력
    repeats = [replace(item, collected_at=now + timedelta(minutes=5)) for item in originals]
    send_articles(sink, topic, repeats)
    rows = wait_until(lambda: (lambda r: r if r and all(x["seen_count"] == 2 for x in r) else None)(
        article_rows(run_id)), timeout) or article_rows(run_id)
    checks.add("F704", "반복 입력 후 행 수 유지 (3행), seen_count=2",
               len(rows) == 3 and all(row["seen_count"] == 2 for row in rows),
               [(row["url"][-1], row["seen_count"]) for row in rows])
    checks.add("F704", "반복 입력은 내용 갱신으로 치지 않음 (updated_at 유지)",
               bool(rows) and all(row["updated_at"] == row["collected_at"] for row in rows))

    # 3. 변경 입력
    edited = replace(originals[0], title=f"AI 반도체 수출 사상 최대 (정정) {run_id}",
                     content="인공지능 반도체 수출이 두 달 연속 사상 최대를 기록했다.",
                     collected_at=now + timedelta(minutes=10))
    send_articles(sink, topic, [edited])
    rows = wait_until(lambda: (lambda r: r if r and "(정정)" in r[0]["title"] else None)(
        article_rows(run_id)), timeout) or article_rows(run_id)
    first = rows[0] if rows else {}
    checks.add("F704", "변경 입력 후 행 수 유지, 제목·updated_at 갱신, 최초 수집 시각 유지",
               len(rows) == 3 and "(정정)" in first.get("title", "")
               and first.get("updated_at") == now + timedelta(minutes=10)
               and first.get("collected_at") == now and first.get("seen_count") == 3,
               {k: str(first.get(k)) for k in ("title", "seen_count", "collected_at", "updated_at")})

    # 4. 오류 메시지 → 분리 기록, 이후 정상 메시지는 계속 처리
    from producer.messages import article_to_message
    broken_value = article_to_message(scenario_article(
        run_id, 9, now, title="   ", content="제목이 비어 있고 발행 시각 형식이 틀림"))
    broken_value["published_at"] = "2026/11/13 10:00"
    bad_lines = [
        f"this is not json {run_id}",
        json.dumps(["array", run_id]),
        json.dumps({"schema_version": 1, "title": f"필수 키 누락 {run_id}"}, ensure_ascii=False),
        json.dumps(broken_value, ensure_ascii=False),
    ]
    send_raw(sink, topic, bad_lines)
    after = scenario_article(run_id, 4, now + timedelta(minutes=11),
                             title=f"오류 메시지 뒤에 들어온 정상 기사 {run_id}",
                             content="깨진 메시지가 있어도 처리는 계속된다.", category="사회")
    send_articles(sink, topic, [after])
    errors_found = wait_until(lambda: (lambda r: r if len(r) >= 4 else None)(error_rows(topic, run_id)),
                              timeout) or error_rows(topic, run_id)
    codes = sorted({(row[0], row[1]) for row in errors_found})
    expected = {("parse", "JSON_PARSE_ERROR"), ("parse", "NOT_JSON_OBJECT"),
                ("parse", "MISSING_FIELD"), ("validate", "EMPTY_FIELD")}
    checks.add("F702", "파싱 실패·구조 불일치 메시지를 stream_error 에 분리 기록",
               expected - {("validate", "EMPTY_FIELD")} <= set(codes), codes)
    checks.add("F703", "필드 누락·시각 형식 오류를 검증 단계에서 분리 기록",
               ("validate", "EMPTY_FIELD") in codes
               and any("published_at" in row[3] for row in errors_found), codes)
    rows = wait_until(lambda: (lambda r: r if len(r) == 4 else None)(article_rows(run_id)), timeout)
    checks.add("F702", "오류 메시지 이후에도 정상 메시지 처리 계속 (4행)", bool(rows),
               f"rows={len(article_rows(run_id))}")
    return True


def verify_topic_messages(checks: Checks, servers: str, topic: str, run_id: str) -> None:
    try:
        records = sample_topic(servers, topic)
    except Exception as exc:
        save("05_topic_messages.txt", f"토픽 조회 실패: {type(exc).__name__}: {exc}")
        checks.add("F701", "토픽 메시지의 필수 필드·시각 형식", False, f"{type(exc).__name__}: {exc}")
        return
    mine = [record for record in records if run_id in record["value"]]
    lines = [f"topic={topic} sampled={len(records)} this_run={len(mine)}", ""]
    lines += [f"partition={r['partition']} offset={r['offset']} key={r['key']}\n  {r['value']}"
              for r in mine]
    save("05_topic_messages.txt", "\n".join(lines))
    required = ("schema_version", "article_id", "url", "title", "content", "source",
                "published_at", "collected_at")
    valid = []
    for record in mine:
        try:
            value = json.loads(record["value"])
        except ValueError:
            continue
        if isinstance(value, dict) and value.get("message_type") == "news_article" \
                and record["key"] == value.get("url"):
            valid.append(all(name in value for name in required)
                         and bool(ISO_UTC.match(value["collected_at"]))
                         and (value["published_at"] is None or bool(ISO_UTC.match(value["published_at"]))))
    checks.add("F701", "토픽 메시지의 필수 필드·시각 형식(UTC ISO 8601)·key=URL",
               len(valid) >= 3 and all(valid), f"checked={len(valid)}")


def verify_events(checks: Checks, sink, topic: str, run_id: str, flink_port: int,
                  timeout: float) -> None:
    now = datetime.now(timezone.utc).replace(microsecond=0)
    stamp = now.isoformat().replace("+00:00", "Z")
    url = f"https://example.com/verify/{run_id}/1"

    def event(number: int, kind: str, **over) -> str:
        value = {"schema_version": 1, "message_type": "user_event",
                 "event_id": f"verify-{run_id}-{number}", "user_id": "verify-user",
                 "event_type": kind, "article_url": url, "occurred_at": stamp, "properties": {}}
        value.update(over)
        return json.dumps(value, ensure_ascii=False)

    lines = [event(1, "view", properties={"dwell_seconds": 30}), event(2, "like"),
             event(3, "search", article_url=None, properties={"query": "반도체"}),
             event(1, "view", properties={"dwell_seconds": 30}),          # 같은 event_id 재전송
             event(4, "purchase"),                                        # 허용되지 않은 종류
             f"{{broken event {run_id}"]                                  # 깨진 JSON
    delivered, errors = send_raw(sink, topic, lines)
    checks.add("F706", "이벤트 6건을 별도 토픽에 전송", delivered == 6 and not errors, errors)

    def stored():
        rows = query("SELECT event_id, event_type, article_id FROM user_event WHERE event_id LIKE %s "
                     "ORDER BY event_id", (f"verify-{run_id}-%",))
        return rows if len(rows) >= 3 else None

    rows = wait_until(stored, timeout) or []
    if not checks.add("F706", "user_event 에 3건 저장 (같은 event_id 는 한 번만)", len(rows) == 3,
                      rows or f"0건 (제한 {timeout}초). 이벤트 Job 상태와 taskmanager 로그 확인"):
        return
    found = wait_until(lambda: (lambda r: r if len(r) >= 2 else None)(error_rows(topic, run_id)),
                       timeout) or error_rows(topic, run_id)
    codes = sorted({(row[0], row[1]) for row in found})
    checks.add("F706", "이벤트 오류를 토픽별로 분리 기록",
               {("parse", "JSON_PARSE_ERROR"), ("validate", "INVALID_EVENT_TYPE")} <= set(codes), codes)
    news_untouched = query("SELECT COUNT(*) FROM stream_error WHERE topic <> %s AND raw_payload LIKE %s",
                           (topic, f"%verify-{run_id}-%"))[0][0] == 0
    try:
        states = flink_jobs(flink_port)
    except Exception as exc:
        states = {"error": str(exc)}
    checks.add("F706", "뉴스 흐름과 섞이지 않고 두 Job 모두 RUNNING",
               news_untouched and all(states.get(name) == "RUNNING" for name in JOB_NAMES), states)


def verify_live(checks: Checks, timeout: float) -> None:
    from producer.config import load_feeds
    names = [source.name for source in load_feeds()]
    before = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(seconds=1)
    ok, output = run([PYTHON, "-m", "producer.kafka_producer", "--once"], timeout=300)
    save("06_live_producer.txt", output)
    sent = sum(int(n) for n in re.findall(r'"sent_count": (\d+)', output))
    checks.add("F701", "실제 RSS 수집분을 Kafka로 전송", ok and sent > 0, f"sent={sent}")

    def arrived():
        rows = query("""SELECT src.name, COUNT(*) FROM news_article
                          CROSS JOIN LATERAL UNNEST(sources) AS src(name)
                         WHERE last_seen_at >= %s AND content_hash IS NOT NULL
                           AND src.name = ANY(%s)
                         GROUP BY src.name""", (before, names))
        return rows if len(rows) == len(names) else None

    rows = wait_until(arrived, timeout, 5) or []
    checks.add("F705", "실제 기사가 Flink를 거쳐 DB에 도달 (수집원별 1건 이상)",
               len(rows) == len(names), rows)


def collect_evidence(run_id: str, use_docker: bool) -> dict:
    if use_docker:
        _, output = run(["docker", "compose", "-f", COMPOSE["flink"], "logs", "--no-color",
                         "--tail", "400", "taskmanager", "job-submitter"], timeout=120)
        marked = [line for line in output.splitlines() if run_id in line or "error recorded" in line
                  or "job-submitter" in line]
        save("07_flink_logs.txt", "\n".join(marked[-200:]) if marked else output[-8000:])
    summary = {
        "news_article_total": query("SELECT COUNT(*) FROM news_article")[0][0],
        "duplicate_url_groups": query(
            "SELECT COUNT(*) FROM (SELECT url FROM news_article GROUP BY url HAVING COUNT(*) > 1) d")[0][0],
        "by_enrich_status": query(
            "SELECT enrich_status, COUNT(*) FROM news_article GROUP BY enrich_status ORDER BY 1"),
        "by_category": query("SELECT category, COUNT(*) FROM news_article GROUP BY category ORDER BY 2 DESC"),
        "by_embedding_model": query(
            "SELECT COALESCE(embedding_model, '(없음)'), COUNT(*) FROM news_article GROUP BY 1 ORDER BY 2 DESC"),
        "stream_error_by_code": query(
            "SELECT topic, stage, error_code, COUNT(*), SUM(seen_count) FROM stream_error "
            "GROUP BY topic, stage, error_code ORDER BY 1, 2, 3"),
        "user_event_by_type": query("SELECT event_type, COUNT(*) FROM user_event GROUP BY 1 ORDER BY 1"),
        "this_run_articles": article_rows(run_id),
    }
    save("08_db_checks.json", json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    return summary


def cleanup(run_id: str) -> str:
    removed = [
        execute("DELETE FROM news_article WHERE url LIKE %s", (f"https://example.com/verify/{run_id}/%",)),
        execute("DELETE FROM stream_error WHERE raw_payload LIKE %s", (f"%{run_id}%",)),
        execute("DELETE FROM user_event WHERE event_id LIKE %s", (f"verify-{run_id}-%",)),
    ]
    return f"검증용 데이터 삭제: news_article {removed[0]}행, stream_error {removed[1]}행, user_event {removed[2]}행"


def report(status: str, started: str, run_id: str, env_note: str, steps: dict, checks: Checks,
           summary: dict | None, notes: list[str]) -> str:
    def cell(value) -> str:
        return str(value if value is not None else "").replace("|", "\\|").replace("\n", " ")[:160]

    out = ["# 7회차 스트리밍 파이프라인 실제 실행 검증 보고서", "",
           f"- 실행 시작(UTC): {started}",
           f"- 보고서 작성(UTC): {datetime.now(timezone.utc).isoformat()}",
           f"- 실행 ID: `{run_id}` (검증용 URL: `https://example.com/verify/{run_id}/N`)",
           f"- **종합 판정: {status}**", f"- 설정: {env_note}",
           "- 본 문서는 스크립트가 실제 실행 결과와 SQL 조회값으로 생성했다. 실행하지 못한 단계는 PASS 로 적지 않는다.",
           ""]
    if steps:
        out += ["## 단계", "", "| 단계 | 결과 |", "|---|---|"]
        out += [f"| {cell(k)} | {cell(v)} |" for k, v in steps.items()]
        out.append("")
    out += ["## 판정", "", "| 요구사항 | 확인 항목 | 결과 | 근거 |", "|---|---|---|---|"]
    out += [f"| {i['requirement']} | {cell(i['check'])} | {i['result']} | {cell(i['detail'])} |"
            for i in checks.items]
    if summary:
        out += ["", "## SQL 조회 요약", "",
                f"- news_article 전체 행: **{summary['news_article_total']}**, 중복 URL 그룹: "
                f"**{summary['duplicate_url_groups']}**",
                f"- 가공 상태별: {summary['by_enrich_status']}",
                f"- 임베딩 모델별: {summary['by_embedding_model']}",
                f"- 분야별: {summary['by_category']}",
                f"- 오류 기록(토픽·단계·코드·행 수·누적 횟수): {summary['stream_error_by_code']}",
                f"- 사용자 이벤트 종류별: {summary['user_event_by_type']}",
                "", "### 이번 실행의 검증 기사", "",
                "| URL | 제목 | 분야 | 키워드 | 상태 | seen | 임베딩 |", "|---|---|---|---|---|---:|---|"]
        out += [f"| {cell(r['url'])} | {cell(r['title'])} | {cell(r['category'])} | {cell(r['keywords'])} "
                f"| {r['enrich_status']} | {r['seen_count']} | {r['embedding_model']} ({r['embedding_dims']}) |"
                for r in summary["this_run_articles"]]
    out += ["", "## 증빙 파일", "",
            "- `01_unit_tests.txt` 단위 테스트", "- `02_install.txt` Python 의존성 설치",
            "- `03_docker_up.txt` 컨테이너 기동", "- `04_flink_jobs.json` Flink Job 상태",
            "- `05_topic_messages.txt` 토픽 메시지 원문", "- `06_live_producer.txt` 실제 RSS 전송 로그",
            "- `07_flink_logs.txt` Flink 처리 로그", "- `08_db_checks.json` SQL 조회 결과", ""]
    out += [f"- {note}" for note in notes]
    return "\n".join(out)


# --------------------------------------------------------------------------- 진입점

def main() -> int:
    parser = argparse.ArgumentParser(description="7회차 스트리밍 파이프라인 통합 검증")
    parser.add_argument("--unit-only", action="store_true", help="단위 테스트만 실행")
    parser.add_argument("--no-docker", action="store_true", help="컨테이너 기동을 생략하고 현재 환경을 검증")
    parser.add_argument("--skip-live", action="store_true", help="실제 RSS 전송 단계를 생략")
    parser.add_argument("--keep-data", action="store_true", help="검증용 행을 지우지 않음")
    parser.add_argument("--no-install", action="store_true", help="pip 의존성 설치 단계를 생략")
    parser.add_argument("--sync-db-password", action="store_true",
                        help="기존 DB 볼륨의 사용자 비밀번호를 .env 값으로 맞춘 뒤 검증 (데이터 유지)")
    parser.add_argument("--timeout", type=int, default=240, help="각 단계에서 처리 완료를 기다리는 시간(초)")
    parser.add_argument("--build-timeout", type=int, default=2400, help="Flink 이미지 빌드·기동 제한(초)")
    args = parser.parse_args()
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")

    started = datetime.now(timezone.utc).isoformat()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + secrets.token_hex(2)
    steps: dict[str, str] = {}
    checks = Checks()
    notes: list[str] = []
    summary = None
    env_note = "미설정"

    say("[1/6] 단위 테스트")
    unit_ok, output = run([PYTHON, "-m", "unittest", "discover", "-s", "tests", "-v"], timeout=300)
    save("01_unit_tests.txt", output)
    checks.add("공통", "단위 테스트", unit_ok, "01_unit_tests.txt 확인")
    if args.unit_only:
        save("OFFLINE_ONLY.txt", f"실행 시각(UTC): {started}\n단위 테스트: {'PASS' if unit_ok else 'FAIL'}\n"
                                 "Kafka·Flink·PostgreSQL 실제 실행 여부: 미수행. 이것만으로 통합 검증 완료 아님.\n")
        return 0 if unit_ok else 1

    sink = None
    try:
        if not args.no_install:
            installed, output = run([PYTHON, "-m", "pip", "install", "-r", "requirements.txt"],
                                    timeout=600)
            save("02_install.txt", output)
            if not checks.add("F705", "Python 의존성 설치 (requirements.txt)", installed,
                              "02_install.txt 확인"):
                raise RuntimeError("Python 패키지 설치 실패")
        env_note = create_env_if_missing()
        from producer.config import load_env_file
        load_env_file()
        from producer.kafka_io import KafkaSink, bootstrap_servers, event_topic, news_topic
        servers, topic, events = bootstrap_servers(), news_topic(), event_topic()
        flink_port = int(os.getenv("FLINK_UI_PORT", "8081"))
        gms = "사용" if os.getenv("GMS_API_KEY") or os.getenv("GMS_KEY") else "미사용(기본값 가공)"
        env_note += f", GMS {gms}"

        say("[2/6] 실행 환경")
        if not args.no_docker and not start_docker(steps, checks, args.build_timeout):
            raise RuntimeError("컨테이너 기동 실패")
        if args.sync_db_password:
            synced, output = sync_db_password()
            if not checks.add("F705", "DB 비밀번호를 .env 값으로 동기화", synced, output):
                raise RuntimeError("DB 비밀번호 동기화 실패")
        service_wait = args.timeout if args.no_docker else max(args.timeout, 300)
        if not wait_services(checks, flink_port, servers, [topic, events], service_wait):
            raise RuntimeError("서비스 준비 실패")

        sink = KafkaSink(servers=servers, client_id="verify-stream")
        say("[3/6] 뉴스 흐름: 정상 · 반복 · 변경 · 오류")
        news_ok = verify_news(checks, sink, topic, run_id, args.timeout)
        verify_topic_messages(checks, servers, topic, run_id)
        say("[4/6] 사용자 이벤트 흐름")
        verify_events(checks, sink, events, run_id, flink_port, args.timeout)
        say("[5/6] 실제 RSS")
        if args.skip_live:
            notes.append("실제 RSS 전송 단계는 --skip-live 로 생략했다.")
        elif not news_ok:
            notes.append("뉴스 흐름이 동작하지 않아 실제 RSS 전송 단계를 생략했다.")
        else:
            verify_live(checks, max(args.timeout, 300))
        say("[6/6] 증빙 수집")
        summary = collect_evidence(run_id, not args.no_docker)
        checks.add("F704", "전체 테이블에 중복 URL 없음", summary["duplicate_url_groups"] == 0,
                   summary["duplicate_url_groups"])
        if not args.keep_data:
            notes.append(cleanup(run_id))
    except Exception as exc:
        steps["중단 사유"] = f"{type(exc).__name__}: {exc}"
        say(f"중단: {type(exc).__name__}: {exc}")
    finally:
        if sink is not None:
            sink.close()

    status = "PASS" if checks.passed and "중단 사유" not in steps else "FAIL"
    save("00_report.md", report(status, started, run_id, env_note, steps, checks, summary, notes))
    save("00_status.json", json.dumps({
        "result": status, "started_at_utc": started, "run_id": run_id, "steps": steps,
        "checks": checks.items, "notes": notes}, ensure_ascii=False, indent=2))
    say(f"최종 결과: {status}\n보고서: {EVIDENCE / '00_report.md'}")
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
