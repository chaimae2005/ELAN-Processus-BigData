# Image Spark commune : master, workers, jobs streaming, Thrift Server.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl rsync && rm -rf /var/lib/apt/lists/*
COPY download_jars.sh /tmp/download_jars.sh
RUN sh /tmp/download_jars.sh /opt/spark/jars
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Même UID que l'image Airflow (50000) pour partager le volume du lakehouse sans conflit de droits
RUN useradd -u 50000 -g 0 -m -d /home/lake lake && mkdir -p /lake && chown -R 50000:0 /lake /opt/spark/work-dir
ENV PYTHONPATH=/opt/jobs PYSPARK_PYTHON=python3 HADOOP_USER_NAME=lake SPARK_WORKER_DIR=/tmp/spark-work SPARK_LOG_DIR=/tmp/spark-logs
USER 50000
WORKDIR /opt/jobs
