#!/bin/bash
# Création des topics. ecom.events garde 90 jours d'historique : c'est le journal rejouable de l'architecture Kappa.
set -e
K=/opt/kafka/bin/kafka-topics.sh
until $K --bootstrap-server kafka:29092 --list >/dev/null 2>&1; do echo "attente de Kafka..."; sleep 3; done
$K --bootstrap-server kafka:29092 --create --if-not-exists --topic ecom.events \
   --partitions 6 --replication-factor 1 --config retention.ms=7776000000 --config compression.type=lz4
# Droit à l'effacement : les topics « users » sont compactés. Pour un même client (clé), le message
# anonymisé remplace les messages nominatifs, au plus tard un jour après (max.compaction.lag.ms).
for T in commerce.public.users pg.app.users; do
  $K --bootstrap-server kafka:29092 --create --if-not-exists --topic $T --partitions 3 --replication-factor 1
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:29092 --alter --topic $T --add-config \
    'cleanup.policy=[compact,delete],retention.ms=2592000000,max.compaction.lag.ms=86400000,min.cleanable.dirty.ratio=0.01' \
    || echo "ATTENTION : compactage non appliqué sur $T"
done
$K --bootstrap-server kafka:29092 --list
