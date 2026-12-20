# Airflow + client Spark (spark-submit en mode client vers le cluster Spark)
FROM apache/airflow:2.10.3-python3.10
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
COPY spark/download_jars.sh /tmp/download_jars.sh
RUN mkdir -p /opt/jars && sh /tmp/download_jars.sh /opt/jars && chown -R airflow:0 /opt/jars
USER airflow
COPY airflow/requirements.txt /tmp/requirements.txt
# On fige la version d'Airflow pour que pip ne la modifie pas en installant les dépendances Spark
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt
ENV PYTHONPATH=/opt/jobs PYSPARK_PYTHON=python3 SPARK_EXTRA_JARS=/opt/jars
