#!/bin/bash
# Crée les bases secondaires et les rôles techniques (exécuté une seule fois au premier démarrage).
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
  CREATE DATABASE airflow;
  CREATE DATABASE superset;
  CREATE ROLE app_user      LOGIN PASSWORD '${APP_DB_PASSWORD}';
  CREATE ROLE spark_writer  LOGIN PASSWORD '${SPARK_DB_PASSWORD}';
  CREATE ROLE bi_reader     LOGIN PASSWORD '${BI_DB_PASSWORD}';
  CREATE ROLE debezium      LOGIN REPLICATION PASSWORD '${DEBEZIUM_DB_PASSWORD}';
  GRANT ALL PRIVILEGES ON DATABASE airflow  TO ${POSTGRES_USER};
  GRANT ALL PRIVILEGES ON DATABASE superset TO ${POSTGRES_USER};
SQL
