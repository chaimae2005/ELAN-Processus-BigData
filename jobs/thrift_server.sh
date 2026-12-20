#!/bin/sh
# Spark Thrift Server : expose le lakehouse Delta en SQL (JDBC/ODBC, port 10000), y compris le cube Gold.
# Les tables et leurs métadonnées (commentaires, propriétaires, classification) sont enregistrées
# depuis governance/register_tables.sql, généré par jobs/catalog.py.
/opt/spark/sbin/start-thriftserver.sh \
  --master "$SPARK_MASTER" \
  --conf spark.cores.max=1 --conf spark.executor.memory=1g \
  --conf spark.driver.host="$SPARK_DRIVER_HOST" \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.warehouse.dir=/lake/_warehouse \
  --conf spark.driver.extraJavaOptions=-Dderby.system.home=/lake/_metastore \
  --hiveconf hive.server2.thrift.port=10000 --hiveconf hive.server2.thrift.bind.host=0.0.0.0
until /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -e "SELECT 1" >/dev/null 2>&1; do sleep 5; done
echo "Thrift Server prêt"
# Enregistrement périodique : les tables Gold apparaissent dès que le premier batch Airflow a tourné
while true; do
  if [ -f /opt/governance/register_tables.sql ]; then
    /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 --force=true -f /opt/governance/register_tables.sql >/tmp/register.log 2>&1 \
      && echo "Catalogue enregistré $(date)"
  fi
  sleep 600
done
