#!/bin/bash
# Création des topics. ecom.events garde 90 jours d'historique : c'est le journal rejouable de l'architecture Kappa.
set -e
K=/opt/kafka/bin/kafka-topics.sh
until $K --bootstrap-server kafka:29092 --list >/dev/null 2>&1; do echo "attente de Kafka..."; sleep 3; done
$K --bootstrap-server kafka:29092 --create --if-not-exists --topic ecom.events \
   --partitions 6 --replication-factor 1 --config retention.ms=7776000000 --config compression.type=lz4
$K --bootstrap-server kafka:29092 --list
