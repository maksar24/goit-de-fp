FROM apache/airflow:2.9.2

USER root

# Java (обовʼязково для PySpark)
RUN apt-get update && apt-get install -y \
    openjdk-17-jdk \
    procps \
    && apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# ⚠️ ПРАВИЛЬНИЙ СПОСІБ встановлення pyspark в Airflow
USER airflow

RUN pip install --no-cache-dir pyspark==3.5.0