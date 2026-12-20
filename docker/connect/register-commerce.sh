#!/bin/sh
set -eu
until curl -fs http://connect:8083/connectors >/dev/null; do sleep 5; done
sed "s/__DEBEZIUM_DB_PASSWORD__/${DEBEZIUM_DB_PASSWORD}/" /cfg/debezium-commerce.json > /tmp/commerce-cfg.json
curl -fsS -X PUT -H 'Content-Type: application/json' --data @/tmp/commerce-cfg.json \
  http://connect:8083/connectors/commerce-cdc/config >/dev/null
echo 'Connecteur CDC du ELAN enregistre.'
