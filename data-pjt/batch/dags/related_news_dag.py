"""관련 기사 추천 결과 정기 갱신 DAG (9회차 F904).

이전 회차가 PostgreSQL(news_article)에 저장한 기사와 임베딩으로 기사별 관련 기사를 다시 계산해
related_news 에 저장하고, 저장된 결과를 검증한다.

작업 흐름
    refresh_related_news  평가 시각(data_interval_end)을 고정해 최근 기사의 추천 결과를 갱신
                          (같은 평가 시각 재실행은 결과를 교체 → 중복 없음, 실패한 기사는 이전 결과 유지)
    verify_related_news   이번 실행(batch_id = Airflow run_id)의 결과를 9개 항목으로 검증

일정  매시 정각 (RELATED_NEWS_SCHEDULE, BATCH_TIMEZONE 기준). 수동 실행은 현재 시각이 평가 시각이다.
경로  data-pjt/recommendation 을 docker-compose-airflow-spark.yml 이 /opt/airflow/recommendation 으로 마운트한다.
      다른 위치에 두었다면 RECOMMENDATION_DIR 로 지정한다.
DB    추천 스크립트가 컨테이너 환경 변수(.env + POSTGRES_HOST=postgres)를 그대로 읽는다.
"""
from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pendulum

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2 (이 저장소의 이미지: 2.10.5)
    from airflow import DAG

try:  # Airflow 3 (standard provider)
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # Airflow 2
    from airflow.operators.bash import BashOperator

DAG_ID = "related_news_refresh"
TIMEZONE = os.environ.get("BATCH_TIMEZONE", "").strip() or "Asia/Seoul"
SCHEDULE = os.environ.get("RELATED_NEWS_SCHEDULE", "").strip() or "0 * * * *"
RETRIES = int(os.environ.get("RELATED_NEWS_RETRIES", "") or 1)
RETRY_DELAY_MINUTES = int(os.environ.get("RELATED_NEWS_RETRY_DELAY_MINUTES", "") or 5)
PYTHON = os.environ.get("RECOMMENDATION_PYTHON", "").strip() or "python"


def _rec_dir() -> str:
    """추천 스크립트 폴더: 환경 변수 → 저장소 구조(data-pjt/recommendation) → 컨테이너 마운트 경로."""
    if os.environ.get("RECOMMENDATION_DIR", "").strip():
        return os.environ["RECOMMENDATION_DIR"].strip()
    parents = list(Path(__file__).resolve().parents)
    # 저장소: data-pjt/batch/dags → data-pjt/recommendation / 컨테이너: /opt/airflow/dags → /opt/airflow/recommendation
    candidates = [p / "recommendation" for p in (parents[2:3] + parents[1:2])]
    for candidate in candidates:
        if (candidate / "refresh_related_news.py").is_file():
            return str(candidate)
    return str(candidates[-1]) if candidates else "recommendation"


REC_DIR = _rec_dir()
AS_OF = "{{ data_interval_end | default('', true) }}"
BATCH_ID = "{{ run_id }}"
# 폴더가 마운트되지 않았으면 원인을 바로 알 수 있게 멈춘다.
ENTER_REC_DIR = (
    f'test -f "{REC_DIR}/refresh_related_news.py" || {{ echo "추천 폴더가 없습니다: {REC_DIR} '
    f'(docker-compose-airflow-spark.yml 의 ./recommendation 마운트 또는 RECOMMENDATION_DIR 확인)"; exit 1; }} '
    f'&& cd "{REC_DIR}"'
)

with DAG(
    dag_id=DAG_ID,
    description="기사별 관련 기사 추천 결과 정기 갱신 (평가 시각 고정, 재실행 시 교체)",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 12, 1, tz=TIMEZONE),
    catchup=False,                      # 밀린 시각은 자동으로 돌리지 않는다
    max_active_runs=1,                  # 두 실행이 같은 기사의 결과를 동시에 바꾸지 않도록 한다
    default_args={
        "owner": "data-pjt",
        "retries": RETRIES,
        "retry_delay": timedelta(minutes=RETRY_DELAY_MINUTES),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["data-pjt", "recommendation"],
    doc_md=__doc__,
) as dag:
    refresh_related_news = BashOperator(
        task_id="refresh_related_news",
        bash_command=(
            f'{ENTER_REC_DIR} && {PYTHON} refresh_related_news.py '
            f'--as-of "{AS_OF}" --batch-id "{BATCH_ID}"'
        ),
    )

    verify_related_news = BashOperator(
        task_id="verify_related_news",
        bash_command=f'{ENTER_REC_DIR} && {PYTHON} verify_related_news.py --batch-id "{BATCH_ID}"',
    )

    refresh_related_news >> verify_related_news
