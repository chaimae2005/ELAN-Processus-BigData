#!/bin/sh
# Attend Kafka Connect puis enregistre (ou met à jour) le connecteur Debezium PostgreSQL (CDC).
set -e
until curl -fs http://connect:8083/connectors >/dev/null; do echo "attente de Kafka Connect..."; sleep 5; done
sed "s/__DEBEZIUM_DB_PASSWORD__/${DEBEZIUM_DB_PASSWORD}/" /cfg/debezium-postgres.json > /tmp/cfg.json
curl -fsS -X PUT -H "Content-Type: application/json" --data @/tmp/cfg.json \
  http://connect:8083/connectors/pg-ecommerce-cdc/config
echo
sleep 5
curl -fsS http://connect:8083/connectors/pg-ecommerce-cdc/status; echo
