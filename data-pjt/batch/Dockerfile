# 8회차 배치 이미지: Airflow + Java + PySpark + PostgreSQL JDBC + 한글 글꼴
#
# Airflow(웹서버·스케줄러)와 Spark(master·worker)가 이 이미지 하나를 함께 쓴다.
# Spark 드라이버는 Airflow 스케줄러 컨테이너에서, 실행기는 Spark worker 컨테이너에서 돌기 때문에
# 두 쪽의 Python·PySpark 버전이 같아야 하는데, 같은 이미지를 쓰면 항상 같다.
#
#   docker compose -f docker-compose-airflow-spark.yml build      (빌드 컨텍스트는 data-pjt/)
ARG AIRFLOW_IMAGE=apache/airflow:2.10.5-python3.11
FROM ${AIRFLOW_IMAGE}

ARG POSTGRES_JDBC_VERSION=42.7.4

USER root
# Java(Spark 실행), 나눔 글꼴(PDF 의 한글), procps(Spark 스크립트가 쓰는 ps)
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless fonts-nanum procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow
COPY batch/requirements.txt /tmp/requirements-batch.txt
# 버전은 Airflow 가 배포하는 constraints 파일로 맞춘다 (Airflow 2.10.5 기준 pyspark 3.5.4, spark provider 5.0.0).
# apache-airflow 를 같은 버전으로 함께 지정해 설치 중에 Airflow 버전이 바뀌지 않게 한다.
RUN PY_MINOR="$(python -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')" \
    && AF_VERSION="$(python -c 'import importlib.metadata as m; print(m.version("apache-airflow"))')" \
    && pip install --no-cache-dir "apache-airflow==${AF_VERSION}" -r /tmp/requirements-batch.txt \
       --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AF_VERSION}/constraints-${PY_MINOR}.txt"

# pip 로 설치된 PySpark 에는 Spark 실행 파일과 jar 가 들어 있다. 그 위치를 SPARK_HOME 으로 쓰고,
# PostgreSQL JDBC 드라이버를 jars/ 에 넣어 드라이버·실행기 양쪽 클래스패스에 올린다.
RUN SPARK_DIR="$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')" \
    && ln -s "${SPARK_DIR}" /home/airflow/spark \
    && JAR="postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    && ( curl -fsSL -o "${SPARK_DIR}/jars/${JAR}" \
           "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/${JAR}" \
         || curl -fsSL -o "${SPARK_DIR}/jars/${JAR}" \
           "https://github.com/pgjdbc/pgjdbc/releases/download/REL${POSTGRES_JDBC_VERSION}/${JAR}" ) \
    && test -s "${SPARK_DIR}/jars/${JAR}"

ENV SPARK_HOME=/home/airflow/spark \
    PYSPARK_PYTHON=python3 \
    PYTHONDONTWRITEBYTECODE=1
