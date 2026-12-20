# Catalogue de données — ELAN

_Généré par `jobs/catalog.py` depuis `governance/catalog.yaml`._
## Lignage

```mermaid
flowchart LR
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_payments["silver.payments"]
  silver_events["silver.events"] --> gold_kpi_commerce_minute["gold.kpi_commerce_minute"]
  kafka_ecom_events["kafka:ecom.events"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_commerce_public_users["kafka:commerce.public.users"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_commerce_public_products["kafka:commerce.public.products"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_commerce_public_orders["kafka:commerce.public.orders"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_commerce_public_order_lines["kafka:commerce.public.order_lines"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_commerce_public_payments["kafka:commerce.public.payments"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_pg_app_users["kafka:pg.app.users"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_pg_app_products["kafka:pg.app.products"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_pg_app_orders["kafka:pg.app.orders"] --> bronze_kafka_raw["bronze.kafka_raw"]
  kafka_pg_app_order_lines["kafka:pg.app.order_lines"] --> bronze_kafka_raw["bronze.kafka_raw"]
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_events["silver.events"]
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_quarantine_events["silver.quarantine_events"]
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_orders["silver.orders"]
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_order_lines["silver.order_lines"]
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_products["silver.products"]
  bronze_kafka_raw["bronze.kafka_raw"] --> silver_customers["silver.customers"]
  silver_events["silver.events"] --> gold_kpi_daily["gold.kpi_daily"]
  silver_events["silver.events"] --> gold_funnel_daily["gold.funnel_daily"]
  silver_orders["silver.orders"] --> gold_sales_cube["gold.sales_cube"]
  silver_order_lines["silver.order_lines"] --> gold_sales_cube["gold.sales_cube"]
  silver_events["silver.events"] --> gold_sales_cube["gold.sales_cube"]
  silver_orders["silver.orders"] --> gold_customer_profiles["gold.customer_profiles"]
  silver_events["silver.events"] --> gold_session_features["gold.session_features"]
  gold_session_features["gold.session_features"] --> gold_abandon_risk["gold.abandon_risk"]
  silver_customers["silver.customers"] --> gold_abandon_risk["gold.abandon_risk"]
  gold_session_features["gold.session_features"] --> gold_model_metrics["gold.model_metrics"]
```

## `silver.payments`

Tentatives de paiement du ELAN, capturées par Debezium, montants convertis de centimes en MAD.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | interne |
| Rétention | 180 jours |
| Amont | bronze.kafka_raw |
| Lignes | 547 |

## `gold.kpi_commerce_minute`

Indicateurs de la boutique ELAN, publiés vers elan_commerce.kpi_1min après le médaillon.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | 180 jours |
| Amont | silver.events |
| Lignes | 8,064 |

## `bronze.kafka_raw`

Messages Kafka bruts (événements web et CDC Debezium), sans transformation ni perte.

| Propriété | Valeur |
|---|---|
| Couche | bronze |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel_direct |
| Rétention | 180 jours ; messages pg.app.users et commerce.public.users masqués après 30 jours (job rgpd_retention) |
| Amont | kafka:ecom.events, kafka:commerce.public.users, kafka:commerce.public.products, kafka:commerce.public.orders, kafka:commerce.public.order_lines, kafka:commerce.public.payments, kafka:pg.app.users, kafka:pg.app.products, kafka:pg.app.orders, kafka:pg.app.order_lines |
| Lignes | 107,283 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `topic` | string | Topic Kafka | — |
| `partition` | int | Partition Kafka | — |
| `offset` | bigint | Offset Kafka (avec topic+partition, identifiant unique du message) | — |
| `kafka_ts` | timestamp | Horodatage d'écriture dans Kafka | — |
| `key` | string | Clé du message (session_id ou clé primaire) | — |
| `value` | string | Charge utile JSON brute | personnel_direct |
| `ingestion_ts` | timestamp | Horodatage d'ingestion dans le lakehouse | — |
| `source` | string | kafka-events ou debezium-cdc | — |
| `ingest_date` | date | Date d'ingestion (partition) | — |

## `silver.events`

Événements de navigation et d'achat nettoyés, typés, dédupliqués (event_id) et pseudonymisés.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel |
| Rétention | 24 mois |
| Amont | bronze.kafka_raw |
| Lignes | 39,014 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `event_id` | string | Identifiant unique de l'événement (clé de déduplication) | — |
| `event_type` | string | session_start, page_view, add_to_cart, remove_from_cart, order_created, payment_succeeded, payment_failed | — |
| `event_time` | timestamp | Horodatage métier (UTC) | — |
| `event_date` | date | Date de l'événement (partition) | — |
| `session_id` | string | Identifiant de session navigateur | — |
| `user_key` | string | Identifiant client pseudonymisé (SHA-256 salé, clé secrète hors lakehouse) | personnel |
| `device` | string | mobile, desktop, tablet ou bot | — |
| `traffic_source` | string | direct, search, social, email, ads, crawler | — |
| `city` | string | Ville (granularité volontairement grossière) | personnel |
| `product_id` | string | Produit concerné | — |
| `category` | string | Catégorie produit | — |
| `price` | double | Prix unitaire (MAD) | — |
| `qty` | int | Quantité | — |
| `order_id` | string | Commande concernée | — |
| `amount` | double | Montant de la commande (MAD) | — |
| `payment_method` | string | carte, paiement_livraison, portefeuille | — |
| `producer` | string | generator ou webapp | — |
| `is_bot` | boolean | Trafic de robot d'indexation (exclu en logique v2) | — |
| `ingestion_ts` | timestamp | Horodatage d'ingestion | — |
| `source` | string | Source technique | — |

## `silver.quarantine_events`

Événements rejetés par les contrôles qualité, avec la liste des règles violées.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel_direct |
| Rétention | 30 jours |
| Amont | bronze.kafka_raw |
| Lignes | 245 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `_raw` | string | JSON brut rejeté | personnel_direct |
| `_errors` | array<string> | Règles de qualité violées | — |
| `kafka_ts` | timestamp | Horodatage Kafka | — |
| `ingestion_ts` | timestamp | Horodatage d'ingestion | — |
| `_partition` | int | Partition Kafka | — |
| `_offset` | bigint | Offset Kafka | — |
| `batch_id` | int | Micro-lot Spark | — |

## `silver.orders`

État courant des commandes, reconstruit depuis le CDC Debezium (dernière version par id).

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel |
| Rétention | 10 ans (obligation comptable) |
| Amont | bronze.kafka_raw |
| Lignes | 1,370 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `id` | string | Identifiant commande | — |
| `user_key` | string | Client pseudonymisé | personnel |
| `session_id` | string | Session ayant créé la commande | — |
| `status` | string | en attente de paiement, payée, paiement refusé | — |
| `total` | double | Montant total (MAD) | — |
| `payment_method` | string | Moyen de paiement | — |
| `city` | string | Ville de livraison | personnel |
| `created_at` | timestamp | Création | — |
| `updated_at` | timestamp | Dernière mise à jour | — |
| `_op` | string | Opération CDC (c, u, d, r) | — |
| `_cdc_ts_ms` | bigint | Horodatage Debezium | — |
| `_cdc_seq` | bigint | Ordre de la modification (partition*1e12 + offset) | — |

## `silver.order_lines`

Lignes de commande (CDC), prix figés au moment de l'achat.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | interne |
| Rétention | 10 ans |
| Amont | bronze.kafka_raw |
| Lignes | 1,837 |

## `silver.products`

Catalogue produits (CDC).

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | public |
| Rétention | illimitée |
| Amont | bronze.kafka_raw |
| Lignes | 44 |

## `silver.customers`

Clients pseudonymisés (sans nom ni e-mail), âge en tranche, consentement marketing.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel |
| Rétention | 3 ans après la dernière commande |
| Amont | bronze.kafka_raw |
| Lignes | 5,122 |

## `gold.kpi_daily`

Indicateurs journaliers par catégorie (CA, commandes, échecs, conversion, panier moyen).

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.events |
| Lignes | 50 |

## `gold.funnel_daily`

Entonnoir de conversion par jour, appareil et canal.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.events |
| Lignes | 108 |

## `gold.sales_cube`

Cube OLAP Spark SQL (GROUP BY CUBE) mois x catégorie x paiement x appareil x ville.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.orders, silver.order_lines, silver.events |
| Lignes | 1,016 |

## `gold.customer_profiles`

Profil RFM par client pseudonymisé et segment.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | personnel |
| Rétention | 3 ans |
| Amont | silver.orders |
| Lignes | 106 |

## `gold.session_features`

Features ML par session panier (point-in-time), cible = paiement réussi.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | personnel |
| Rétention | 24 mois |
| Amont | silver.events |
| Lignes | 729 |

## `gold.abandon_risk`

Score de risque d'abandon des paniers récents (modèle champion MLflow).

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | personnel |
| Rétention | 90 jours |
| Amont | gold.session_features, silver.customers |
| Lignes | 421 |

## `gold.model_metrics`

Historique des métriques d'évaluation des modèles entraînés.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | gold.session_features |
| Lignes | 15 |
