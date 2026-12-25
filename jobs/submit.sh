#!/bin/sh
# Lance un job PySpark sur le cluster Spark (mode client : le driver tourne dans ce conteneur).
# Usage : sh submit.sh <job.py> [arguments...]
JOB=$1; shift
# paquet "common" envoyé aux exécuteurs
(cd /opt/jobs && python3 -c "import shutil; shutil.make_archive('/tmp/common', 'zip', '.', 'common')")
JARS=""
if [ -n "$SPARK_EXTRA_JARS" ]; then JARS="--jars $(ls $SPARK_EXTRA_JARS/*.jar | tr '\n' ',' | sed 's/,$//')"; fi
SUBMIT=spark-submit
[ -x /opt/spark/bin/spark-submit ] && SUBMIT=/opt/spark/bin/spark-submit
exec $SUBMIT \
  --master "${SPARK_MASTER:-local[*]}" \
  --conf spark.driver.host="${SPARK_DRIVER_HOST:-$(hostname)}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max="${CORES_MAX:-4}" \
  --conf spark.executor.memory="${EXECUTOR_MEMORY:-1g}" \
  --conf spark.driver.memory="${DRIVER_MEMORY:-1g}" \
  --conf spark.sql.shuffle.partitions="${SHUFFLE_PARTITIONS:-8}" \
  --conf spark.driver.extraJavaOptions="-XX:+ExitOnOutOfMemoryError" \
  --conf spark.ui.retainedJobs=50 --conf spark.ui.retainedStages=50 --conf spark.ui.retainedTasks=2000 \
  --conf spark.sql.ui.retainedExecutions=10 --conf spark.sql.streaming.numRecentProgressUpdates=5 \
  ${BUFFER_PAGE_SIZE:+--conf spark.buffer.pageSize=$BUFFER_PAGE_SIZE} \
  --py-files /tmp/common.zip \
  $JARS \
  /opt/jobs/$JOB "$@"
