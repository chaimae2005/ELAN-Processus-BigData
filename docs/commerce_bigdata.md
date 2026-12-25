# ÉLAN — Composants de la plateforme

La boutique FastAPI émet les événements web et enregistre les achats dans PostgreSQL.
Le connecteur `commerce-cdc` capture les changements avec Debezium.
Kafka alimente Bronze, Silver puis Gold dans Delta Lake.

Great Expectations contrôle les données. Les lignes invalides sont conservées en
quarantaine et les événements sont dédupliqués sur `event_id`.
Le cube Spark SQL agrège les ventes selon le temps, la catégorie, le paiement,
l'appareil et la ville. Les features alimentent trois modèles Spark MLlib, avec
séparation temporelle train/validation/test. MLflow suit les expériences et modèles.

Airflow orchestre les traitements, le scoring, le catalogue et la maintenance RGPD.
Le dashboard présente les ventes et alertes ; Grafana surveille les flux.
Le rejeu Kappa compare deux logiques à partir du même journal Kafka.

Les identifiants client sont pseudonymisés en Silver et les rôles séparent les accès.
Les demandes d'effacement sont traitées par Airflow, même si une étape précédente a échoué.
