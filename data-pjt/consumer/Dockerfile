# Flink 실행 환경 이미지 (JobManager · TaskManager · Job 제출 공용)
#   = 공식 Flink 이미지 + Python/PyFlink + Kafka 커넥터 + PostgreSQL 드라이버 + Consumer 코드
# 빌드 컨텍스트는 data-pjt/ 이다 (docker-compose-flink.yml 참고).
ARG FLINK_IMAGE=flink:1.20.5-java17
FROM ${FLINK_IMAGE}

ARG KAFKA_CONNECTOR_VERSION=3.4.0-1.20
ARG MAVEN_REPO=https://repo1.maven.org/maven2

USER root

# Flink 1.20 공식 이미지는 Ubuntu 22.04 기반이라 apt의 python3 는 3.10 이다 (PyFlink 1.20 지원 범위).
# Flink 공식 문서의 PyFlink 이미지 예시와 같은 패키지 구성이다. python3-pip 의 권장 패키지로
# 컴파일러가 함께 설치되어, 휠이 없는 의존성도 빌드할 수 있다.
RUN apt-get update \
 && apt-get install -y python3 python3-pip python3-dev \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && rm -rf /var/lib/apt/lists/*

# PyFlink 버전은 이미지에 들어 있는 Flink 버전과 정확히 맞춘다 (flink-dist jar 이름에서 읽는다).
RUN FLINK_VERSION="$(ls /opt/flink/lib/flink-dist-*.jar | sed -E 's/.*flink-dist-([0-9.]+)\.jar/\1/')" \
 && echo "Flink ${FLINK_VERSION} / $(python3 --version)" \
 && pip3 install --no-cache-dir "setuptools<81" "apache-flink==${FLINK_VERSION}" psycopg2-binary==2.9.10

# Kafka 커넥터는 Flink 배포본에 포함되지 않으므로 lib/ 에 추가한다 (Flink 1.20 ↔ 커넥터 3.x-1.20).
RUN wget -nv -O "/opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
    "${MAVEN_REPO}/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"

# Job 제출 프로세스와 TaskManager의 Python 작업자가 같은 경로에서 consumer 패키지를 찾는다.
ENV PYTHONPATH=/opt/pipeline \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY consumer /opt/pipeline/consumer
COPY config /opt/pipeline/config
COPY postgres /opt/pipeline/postgres
COPY tests/fixtures /opt/pipeline/tests/fixtures

# 체크포인트 저장 위치: JobManager와 TaskManager가 같은 볼륨을 이 경로에 마운트한다.
RUN mkdir -p /opt/flink/checkpoints \
 && chown -R flink:flink /opt/pipeline /opt/flink/checkpoints /opt/flink/lib

# 사용자 전환은 공식 엔트리포인트가 수행한다 (root로 설정 파일을 준비한 뒤 flink 사용자로 실행).
