FROM apache/airflow:slim-3.4.1-python3.12

USER airflow

COPY --chown=airflow:root requirements-phase4.txt /tmp/orderflow-requirements.txt

RUN python -m venv /home/airflow/orderflow-venv \
    && /home/airflow/orderflow-venv/bin/python -m pip install \
        --no-cache-dir \
        -r /tmp/orderflow-requirements.txt \
    && /home/airflow/orderflow-venv/bin/python -m pip check


# ==========================================
# Phase 5 - Spark runtime
# ==========================================

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o airflow -g root -m 0775 \
        /opt/orderflow-spark/data

USER airflow

COPY --chown=airflow:root requirements-phase5.txt /tmp/orderflow-spark-requirements.txt

RUN /home/airflow/orderflow-venv/bin/python -m pip install \
        --no-cache-dir \
        -r /tmp/orderflow-spark-requirements.txt \
    && /home/airflow/orderflow-venv/bin/python -m pip check

ENV SPARK_LOCAL_IP=127.0.0.1
ENV PYSPARK_SUBMIT_ARGS="--driver-memory 768m pyspark-shell"