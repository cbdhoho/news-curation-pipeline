"""Flink Job 진입점 (F702~F704, F706): Kafka → 검증·가공 → PostgreSQL.

뉴스 파이프라인
    Kafka[news-articles] → 파싱·검증 ─(key_by url)→ URL별 상태·GMS 가공 → DB Sink → print
                               └─ 오류(사이드 출력) ──────────────┴────────→ stream_error → print
이벤트 파이프라인 (선택, 별도 Job으로 제출해 뉴스 처리와 독립 실행)
    Kafka[user-events] → 파싱·검증 → user_event 저장 → print
                               └─ 오류(사이드 출력) → stream_error → print

실행
    # Flink 클러스터 (docker-compose-flink.yml 의 job-submitter 가 자동으로 수행)
    flink run -d -py /opt/pipeline/consumer/flink_job.py --pipeline news
    flink run -d -py /opt/pipeline/consumer/flink_job.py --pipeline events
    # Kafka 없이 파일(한 줄 = 메시지 한 건)로 같은 토폴로지를 로컬 미니 클러스터에서 실행
    python -m consumer.flink_job --pipeline news --input-file tests/fixtures/sample_messages.jsonl
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:  # `flink run -py consumer/flink_job.py` 처럼 스크립트로 실행될 때
    sys.path.insert(0, str(_ROOT))
# 로컬 미니 클러스터의 Python 작업자도 consumer 패키지를 찾을 수 있게 한다.
# (Flink 컨테이너는 이미지의 PYTHONPATH=/opt/pipeline 을 그대로 쓴다.)
if str(_ROOT) not in os.environ.get("PYTHONPATH", "").split(os.pathsep):
    os.environ["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(_ROOT), os.environ.get("PYTHONPATH", "")) if part)

from pyflink.common import Configuration, Time, Types, WatermarkStrategy  # noqa: E402
from pyflink.common.serialization import SimpleStringSchema  # noqa: E402
from pyflink.datastream import (KeyedProcessFunction, OutputTag, ProcessFunction,  # noqa: E402
                                StreamExecutionEnvironment)
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor  # noqa: E402

from consumer import flink_state as fs  # noqa: E402
from consumer.db_sink import PgWriter, SinkDataError, _is_connection_error  # noqa: E402
from consumer.enrich import Enricher  # noqa: E402
from consumer.events import EVENT_REQUIRED_FIELDS, validate_event  # noqa: E402
from consumer.settings import Settings  # noqa: E402

LOG = logging.getLogger("consumer.flink_job")
ERROR_TAG = OutputTag("stream-errors", Types.STRING())
NEWS_JOB_NAME = "news-article-pipeline"
EVENT_JOB_NAME = "user-event-pipeline"


def _error_json(topic: str, stage: str, code: str, message: str, raw) -> str:
    return json.dumps(fs.error_record(topic, stage, code, message, raw), ensure_ascii=False)


# --------------------------------------------------------------------------- 뉴스 연산자

class ParseNewsFunction(ProcessFunction):
    """F702·F703: JSON 파싱 → 기본 구조 확인 → 필드 검증·정제. 실패는 사이드 출력으로 분리한다."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.topic = settings.news_topic
        self._boilerplate = ()

    def open(self, runtime_context):
        logging.getLogger("consumer").setLevel(logging.INFO)
        self._boilerplate = fs.compile_patterns(
            self.settings.news_domain.get("boilerplate_patterns"))

    def process_element(self, value, ctx):
        try:
            article = fs.validate_article(fs.parse_message(value), self._boilerplate)
        except fs.StreamError as exc:
            LOG.warning("[%s] 메시지 분리 stage=%s code=%s detail=%s",
                        self.topic, exc.stage, exc.code, exc.message)
            yield ERROR_TAG, _error_json(self.topic, exc.stage, exc.code, exc.message, value)
            return
        except Exception as exc:  # 예기치 못한 오류도 Job 전체를 멈추지 않는다
            LOG.exception("[%s] 검증 중 예외", self.topic)
            yield ERROR_TAG, _error_json(self.topic, "process", "UNEXPECTED_ERROR",
                                         f"{type(exc).__name__}: {exc}", value)
            return
        LOG.info("[%s] 검증 통과 url=%s", self.topic, article["url"])
        yield article["url"], json.dumps(article, ensure_ascii=False)


class ArticleStateFunction(KeyedProcessFunction):
    """F703: URL별 keyed state로 신규·변경·재시도·동일을 가려 필요한 기사만 GMS로 가공한다."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.topic = settings.news_topic
        self.state = None
        self.enricher = None
        self.writer = None

    def open(self, runtime_context):
        logging.getLogger("consumer").setLevel(logging.INFO)
        descriptor = ValueStateDescriptor("url_state", Types.STRING())
        if self.settings.state_ttl_hours > 0:
            ttl = (StateTtlConfig.new_builder(Time.hours(self.settings.state_ttl_hours))
                   .set_update_type(StateTtlConfig.UpdateType.OnReadAndWrite)
                   .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                   .build())
            descriptor.enable_time_to_live(ttl)
        self.state = runtime_context.get_state(descriptor)
        self.enricher = Enricher(self.settings)
        if self.settings.state_hydrate_from_db:
            self.writer = PgWriter(self.settings)
            self.writer.ensure_schema()

    def close(self):
        if self.writer is not None:
            self.writer.close()

    def process_element(self, value, ctx):
        url, payload = value
        try:
            article = json.loads(payload)
            state = fs.UrlState.loads(self.state.value())
            hydrated = False
            if state is None and self.writer is not None:
                # Job을 다시 제출하면 Flink 상태가 비어 있다. DB에 저장된 상태를 읽어 와
                # 이미 가공한 기사에 GMS를 다시 호출하지 않는다.
                state = self.writer.lookup_state(url)
                hydrated = state is not None
            action = fs.decide_action(state, article["content_hash"], article["collected_at"],
                                      gms_enabled=self.settings.gms_enabled,
                                      max_attempts=self.settings.enrich_max_attempts)
            if action == fs.ACTION_STALE:
                # 이미 처리한 것보다 먼저 수집된 다른 내용(재처리·순서 역전): 가공하지 않는다
                if hydrated:
                    self.state.update(state.dumps())
                yield json.dumps({"action": action, "article": article}, ensure_ascii=False)
                return
            seen_at = fs.later(state.last_seen_at if state else None, article["collected_at"])
            if action == fs.ACTION_UNCHANGED:
                if hydrated or seen_at != state.last_seen_at:
                    self.state.update(fs.UrlState(state.content_hash, state.enrich_status,
                                                  state.enrich_attempts, seen_at).dumps())
                yield json.dumps({"action": action, "article": article}, ensure_ascii=False)
                return
            enrichment = self.enricher.enrich(article, fs.previous_attempts(state, action))
            self.state.update(fs.UrlState(article["content_hash"], enrichment["enrich_status"],
                                          enrichment["enrich_attempts"], seen_at).dumps())
            yield json.dumps({"action": action, "article": article, "enrichment": enrichment},
                             ensure_ascii=False)
        except Exception as exc:
            if _is_connection_error(exc):
                raise  # DB 장애: Job을 재시작해 체크포인트 이후 메시지를 다시 처리한다
            LOG.exception("[%s] 가공 중 예외 url=%s", self.topic, url)
            yield ERROR_TAG, _error_json(self.topic, "process", "UNEXPECTED_ERROR",
                                         f"{type(exc).__name__}: {exc}", payload)


class ArticleSinkFunction(ProcessFunction):
    """F704: 가공 결과를 PostgreSQL에 멱등 저장한다."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.topic = settings.news_topic
        self.writer = None
        self.enricher = None

    def open(self, runtime_context):
        logging.getLogger("consumer").setLevel(logging.INFO)
        self.writer = PgWriter(self.settings)
        self.writer.ensure_schema()

    def close(self):
        if self.writer is not None:
            self.writer.close()

    def process_element(self, value, ctx):
        record = json.loads(value)
        action, article = record["action"], record["article"]
        enrichment = record.get("enrichment")
        try:
            if action == fs.ACTION_STALE:
                outcome = "stale"
            elif action == fs.ACTION_UNCHANGED:
                if self.writer.touch_article(article):
                    outcome = "unchanged"
                else:
                    # 상태는 '동일'인데 DB에 같은 내용의 행이 없다(행 삭제 등). 다시 가공해 복구한다.
                    if self.enricher is None:
                        self.enricher = Enricher(self.settings)
                    enrichment = self.enricher.enrich(article)
                    outcome = self.writer.write_article(article, enrichment)
                    if outcome != "stale":
                        outcome = "repaired-" + outcome
            else:
                outcome = self.writer.write_article(article, enrichment)
        except SinkDataError as exc:
            LOG.error("[%s] DB가 거부한 메시지 url=%s reason=%s", self.topic, article["url"], exc)
            yield ERROR_TAG, _error_json(self.topic, "sink", "DB_REJECTED", str(exc),
                                         {key: article[key] for key in ("article_id", "url", "title")})
            return
        detail = ""
        if enrichment is not None:
            detail = (f" category={enrichment['category']} status={enrichment['enrich_status']}"
                      f" keywords={json.dumps(enrichment['keywords'], ensure_ascii=False)}")
        line = f"[{self.topic}] {outcome} action={action}{detail} url={article['url']}"
        LOG.info(line)
        yield line


# --------------------------------------------------------------------------- 이벤트 연산자

class ParseEventFunction(ProcessFunction):
    """F706: 사용자 행동 이벤트의 파싱·검증. 뉴스와 다른 필수 필드·식별 기준을 쓴다."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.topic = settings.event_topic

    def open(self, runtime_context):
        logging.getLogger("consumer").setLevel(logging.INFO)

    def process_element(self, value, ctx):
        try:
            event = validate_event(fs.parse_message(value, EVENT_REQUIRED_FIELDS),
                                   self.settings.event_domain)
        except fs.StreamError as exc:
            LOG.warning("[%s] 메시지 분리 stage=%s code=%s detail=%s",
                        self.topic, exc.stage, exc.code, exc.message)
            yield ERROR_TAG, _error_json(self.topic, exc.stage, exc.code, exc.message, value)
            return
        except Exception as exc:
            LOG.exception("[%s] 검증 중 예외", self.topic)
            yield ERROR_TAG, _error_json(self.topic, "process", "UNEXPECTED_ERROR",
                                         f"{type(exc).__name__}: {exc}", value)
            return
        yield json.dumps(event, ensure_ascii=False)


class EventSinkFunction(ProcessFunction):
    """F706: user_event 테이블에 event_id 기준으로 한 번만 저장한다."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.topic = settings.event_topic
        self.writer = None

    def open(self, runtime_context):
        logging.getLogger("consumer").setLevel(logging.INFO)
        self.writer = PgWriter(self.settings)
        self.writer.ensure_schema()

    def close(self):
        if self.writer is not None:
            self.writer.close()

    def process_element(self, value, ctx):
        event = json.loads(value)
        try:
            outcome = self.writer.write_event(event)
        except SinkDataError as exc:
            LOG.error("[%s] DB가 거부한 이벤트 event_id=%s reason=%s",
                      self.topic, event["event_id"], exc)
            yield ERROR_TAG, _error_json(self.topic, "sink", "DB_REJECTED", str(exc), event)
            return
        line = (f"[{self.topic}] {outcome} event_id={event['event_id']} user={event['user_id']}"
                f" type={event['event_type']}")
        LOG.info(line)
        yield line


# --------------------------------------------------------------------------- 공통 연산자

class ErrorSinkFunction(ProcessFunction):
    """분리된 오류 메시지를 stream_error 테이블과 로그에 남긴다."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.writer = None

    def open(self, runtime_context):
        logging.getLogger("consumer").setLevel(logging.INFO)
        self.writer = PgWriter(self.settings)
        self.writer.ensure_schema()

    def close(self):
        if self.writer is not None:
            self.writer.close()

    def process_element(self, value, ctx):
        error = json.loads(value)
        saved = "recorded"
        try:
            self.writer.write_error(error)
        except SinkDataError as exc:
            saved = "not-recorded"
            LOG.error("오류 기록 실패 topic=%s code=%s reason=%s",
                      error["topic"], error["error_code"], exc)
        line = (f"[{error['topic']}] error {saved} stage={error['stage']}"
                f" code={error['error_code']} detail={error['error_message'][:200]}")
        LOG.warning(line)
        yield line


# --------------------------------------------------------------------------- 토폴로지

def build_news_pipeline(stream, settings: Settings) -> None:
    parsed = (stream.process(ParseNewsFunction(settings),
                             output_type=Types.TUPLE([Types.STRING(), Types.STRING()]))
              .name("news: parse + validate").uid("news-parse"))
    enriched = (parsed.key_by(lambda item: item[0], key_type=Types.STRING())
                .process(ArticleStateFunction(settings), output_type=Types.STRING())
                .name("news: url state + enrich").uid("news-enrich"))
    stored = (enriched.process(ArticleSinkFunction(settings), output_type=Types.STRING())
              .name("news: postgres sink").uid("news-sink"))
    stored.print().name("news: result log")
    errors = (parsed.get_side_output(ERROR_TAG)
              .union(enriched.get_side_output(ERROR_TAG), stored.get_side_output(ERROR_TAG)))
    (errors.process(ErrorSinkFunction(settings), output_type=Types.STRING())
     .name("news: error sink").uid("news-error-sink")
     .print().name("news: error log"))


def build_event_pipeline(stream, settings: Settings) -> None:
    parsed = (stream.process(ParseEventFunction(settings), output_type=Types.STRING())
              .name("events: parse + validate").uid("events-parse"))
    stored = (parsed.process(EventSinkFunction(settings), output_type=Types.STRING())
              .name("events: postgres sink").uid("events-sink"))
    stored.print().name("events: result log")
    errors = parsed.get_side_output(ERROR_TAG).union(stored.get_side_output(ERROR_TAG))
    (errors.process(ErrorSinkFunction(settings), output_type=Types.STRING())
     .name("events: error sink").uid("events-error-sink")
     .print().name("events: error log"))


def kafka_stream(env, settings: Settings, topic: str, group_id: str, name: str):
    """Kafka 토픽을 지속적으로 읽는 소스. 오프셋은 체크포인트 완료 시 커밋된다."""
    from pyflink.datastream.connectors.kafka import (KafkaOffsetResetStrategy,
                                                     KafkaOffsetsInitializer, KafkaSource)
    reset = (KafkaOffsetResetStrategy.EARLIEST if settings.starting_offsets == "earliest"
             else KafkaOffsetResetStrategy.LATEST)
    builder = (KafkaSource.builder()
               .set_bootstrap_servers(settings.kafka_bootstrap_servers)
               .set_topics(topic)
               .set_group_id(group_id)
               .set_client_id_prefix(group_id)
               .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(reset))
               .set_value_only_deserializer(SimpleStringSchema())
               .set_property("partition.discovery.interval.ms", "60000"))
    if settings.checkpoint_interval_ms <= 0:  # 체크포인트를 끄면 Kafka 자동 커밋에 맡긴다
        builder = builder.set_property("enable.auto.commit", "true")
    return env.from_source(builder.build(), WatermarkStrategy.no_watermarks(), name).uid(name)


def file_stream(env, path: Path, name: str):
    """파일의 각 줄을 메시지 한 건으로 읽는 유한 소스 (Kafka 없이 토폴로지를 검증할 때)."""
    lines = [line for line in path.read_text(encoding="utf-8-sig").splitlines() if line.strip()]
    if not lines:
        raise ValueError(f"입력 파일에 메시지가 없습니다: {path}")
    return env.from_collection(lines, type_info=Types.STRING()).name(name)


def build_environment(settings: Settings, bounded_input: bool) -> StreamExecutionEnvironment:
    conf = Configuration()
    # GMS 호출처럼 느린 연산이 한 번에 몰리지 않도록 Python 연산자의 묶음 크기를 줄인다.
    # (체크포인트는 진행 중인 묶음이 끝나야 완료된다.)
    conf.set_string("python.fn-execution.bundle.size", os.getenv("PYFLINK_BUNDLE_SIZE", "20"))
    conf.set_string("python.fn-execution.bundle.time", os.getenv("PYFLINK_BUNDLE_TIME_MS", "1000"))
    if "PYFLINK_GATEWAY_PORT" not in os.environ:  # flink run 이 아닌 로컬 미니 클러스터 실행
        conf.set_string("python.executable", sys.executable)
        conf.set_string("python.client.executable", sys.executable)
    if bounded_input:
        conf.set_string("restart-strategy.type", "none")  # 검증용 실행은 실패를 바로 드러낸다
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(settings.parallelism)
    if settings.checkpoint_interval_ms > 0:
        env.enable_checkpointing(settings.checkpoint_interval_ms)
        checkpoints = env.get_checkpoint_config()
        checkpoints.set_min_pause_between_checkpoints(max(settings.checkpoint_interval_ms // 2, 1))
        checkpoints.set_checkpoint_timeout(5 * 60 * 1000)
        checkpoints.set_tolerable_checkpoint_failure_number(10)
    return env


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kafka → Flink → PostgreSQL 스트리밍 Job")
    parser.add_argument("--pipeline", choices=["news", "events", "all"],
                        default=os.getenv("PIPELINE", "news"),
                        help="실행할 흐름. 기본은 환경변수 PIPELINE 또는 news")
    parser.add_argument("--input-file", type=Path,
                        help="Kafka 대신 읽을 뉴스 메시지 파일 (한 줄 = 메시지 한 건)")
    parser.add_argument("--event-input-file", type=Path,
                        help="Kafka 대신 읽을 이벤트 메시지 파일")
    parser.add_argument("--job-name", default=None, help="Flink Job 이름 (기본: 흐름별 고정 이름)")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s %(message)s")
    settings = Settings.from_env()
    run_news = args.pipeline in ("news", "all")
    run_events = args.pipeline in ("events", "all")
    bounded = bool(args.input_file or args.event_input_file)
    if bounded and ((run_news and not args.input_file) or (run_events and not args.event_input_file)):
        parser.error("파일 입력으로 실행할 때는 선택한 흐름마다 입력 파일을 지정해야 합니다")
    LOG.info("Job 설정 pipeline=%s %s", args.pipeline, json.dumps(settings.masked(), ensure_ascii=False))

    env = build_environment(settings, bounded)
    if run_news:
        source = (file_stream(env, args.input_file, "news-file-source") if bounded else
                  kafka_stream(env, settings, settings.news_topic, settings.news_group_id,
                               "news-kafka-source"))
        build_news_pipeline(source, settings)
    if run_events:
        source = (file_stream(env, args.event_input_file, "events-file-source") if bounded else
                  kafka_stream(env, settings, settings.event_topic, settings.event_group_id,
                               "events-kafka-source"))
        build_event_pipeline(source, settings)

    default_name = {"news": NEWS_JOB_NAME, "events": EVENT_JOB_NAME,
                    "all": "news-and-event-pipeline"}[args.pipeline]
    env.execute(args.job_name or default_name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
