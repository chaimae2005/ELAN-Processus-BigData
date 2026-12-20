-- Généré par jobs/catalog.py : exécuté par le Spark Thrift Server au démarrage
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.payments;
CREATE TABLE IF NOT EXISTS silver.payments USING DELTA LOCATION '/lake/silver/payments'
  COMMENT 'Tentatives de paiement du ELAN, capturées par Debezium, montants convertis de centimes en MAD.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='interne', 'retention'='180 jours', 'upstream'='bronze.kafka_raw');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.kpi_commerce_minute;
CREATE TABLE IF NOT EXISTS gold.kpi_commerce_minute USING DELTA LOCATION '/lake/gold/kpi_commerce_minute'
  COMMENT 'Indicateurs de la boutique ELAN, publiés vers elan_commerce.kpi_1min après le médaillon.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='180 jours', 'upstream'='silver.events');
CREATE DATABASE IF NOT EXISTS bronze;
DROP TABLE IF EXISTS bronze.kafka_raw;
CREATE TABLE IF NOT EXISTS bronze.kafka_raw USING DELTA LOCATION '/lake/bronze/kafka_raw'
  COMMENT 'Messages Kafka bruts (événements web et CDC Debezium), sans transformation ni perte.'
  TBLPROPERTIES ('layer'='bronze', 'owner'='ingestion', 'classification'='personnel_direct', 'retention'='180 jours ; messages pg.app.users et commerce.public.users masqués après 30 jours (job rgpd_retention)', 'upstream'='kafka:ecom.events,kafka:commerce.public.users,kafka:commerce.public.products,kafka:commerce.public.orders,kafka:commerce.public.order_lines,kafka:commerce.public.payments,kafka:pg.app.users,kafka:pg.app.products,kafka:pg.app.orders,kafka:pg.app.order_lines');
ALTER TABLE bronze.kafka_raw ALTER COLUMN `topic` COMMENT 'Topic Kafka';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `partition` COMMENT 'Partition Kafka';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `offset` COMMENT 'Offset Kafka (avec topic+partition, identifiant unique du message)';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `kafka_ts` COMMENT 'Horodatage d''écriture dans Kafka';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `key` COMMENT 'Clé du message (session_id ou clé primaire)';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `value` COMMENT 'Charge utile JSON brute';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `ingestion_ts` COMMENT 'Horodatage d''ingestion dans le lakehouse';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `source` COMMENT 'kafka-events ou debezium-cdc';
ALTER TABLE bronze.kafka_raw ALTER COLUMN `ingest_date` COMMENT 'Date d''ingestion (partition)';
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.events;
CREATE TABLE IF NOT EXISTS silver.events USING DELTA LOCATION '/lake/silver/events'
  COMMENT 'Événements de navigation et d''achat nettoyés, typés, dédupliqués (event_id) et pseudonymisés.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='personnel', 'retention'='24 mois', 'upstream'='bronze.kafka_raw');
ALTER TABLE silver.events ALTER COLUMN `event_id` COMMENT 'Identifiant unique de l''événement (clé de déduplication)';
ALTER TABLE silver.events ALTER COLUMN `event_type` COMMENT 'session_start, page_view, add_to_cart, remove_from_cart, order_created, payment_succeeded, payment_failed';
ALTER TABLE silver.events ALTER COLUMN `event_time` COMMENT 'Horodatage métier (UTC)';
ALTER TABLE silver.events ALTER COLUMN `event_date` COMMENT 'Date de l''événement (partition)';
ALTER TABLE silver.events ALTER COLUMN `session_id` COMMENT 'Identifiant de session navigateur';
ALTER TABLE silver.events ALTER COLUMN `user_key` COMMENT 'Identifiant client pseudonymisé (SHA-256 salé, clé secrète hors lakehouse)';
ALTER TABLE silver.events ALTER COLUMN `device` COMMENT 'mobile, desktop, tablet ou bot';
ALTER TABLE silver.events ALTER COLUMN `traffic_source` COMMENT 'direct, search, social, email, ads, crawler';
ALTER TABLE silver.events ALTER COLUMN `city` COMMENT 'Ville (granularité volontairement grossière)';
ALTER TABLE silver.events ALTER COLUMN `product_id` COMMENT 'Produit concerné';
ALTER TABLE silver.events ALTER COLUMN `category` COMMENT 'Catégorie produit';
ALTER TABLE silver.events ALTER COLUMN `price` COMMENT 'Prix unitaire (MAD)';
ALTER TABLE silver.events ALTER COLUMN `qty` COMMENT 'Quantité';
ALTER TABLE silver.events ALTER COLUMN `order_id` COMMENT 'Commande concernée';
ALTER TABLE silver.events ALTER COLUMN `amount` COMMENT 'Montant de la commande (MAD)';
ALTER TABLE silver.events ALTER COLUMN `payment_method` COMMENT 'carte, paiement_livraison, portefeuille';
ALTER TABLE silver.events ALTER COLUMN `producer` COMMENT 'generator ou webapp';
ALTER TABLE silver.events ALTER COLUMN `is_bot` COMMENT 'Trafic de robot d''indexation (exclu en logique v2)';
ALTER TABLE silver.events ALTER COLUMN `ingestion_ts` COMMENT 'Horodatage d''ingestion';
ALTER TABLE silver.events ALTER COLUMN `source` COMMENT 'Source technique';
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.quarantine_events;
CREATE TABLE IF NOT EXISTS silver.quarantine_events USING DELTA LOCATION '/lake/silver/quarantine_events'
  COMMENT 'Événements rejetés par les contrôles qualité, avec la liste des règles violées.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='personnel_direct', 'retention'='30 jours', 'upstream'='bronze.kafka_raw');
ALTER TABLE silver.quarantine_events ALTER COLUMN `_raw` COMMENT 'JSON brut rejeté';
ALTER TABLE silver.quarantine_events ALTER COLUMN `_errors` COMMENT 'Règles de qualité violées';
ALTER TABLE silver.quarantine_events ALTER COLUMN `kafka_ts` COMMENT 'Horodatage Kafka';
ALTER TABLE silver.quarantine_events ALTER COLUMN `ingestion_ts` COMMENT 'Horodatage d''ingestion';
ALTER TABLE silver.quarantine_events ALTER COLUMN `_partition` COMMENT 'Partition Kafka';
ALTER TABLE silver.quarantine_events ALTER COLUMN `_offset` COMMENT 'Offset Kafka';
ALTER TABLE silver.quarantine_events ALTER COLUMN `batch_id` COMMENT 'Micro-lot Spark';
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.orders;
CREATE TABLE IF NOT EXISTS silver.orders USING DELTA LOCATION '/lake/silver/orders'
  COMMENT 'État courant des commandes, reconstruit depuis le CDC Debezium (dernière version par id).'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='personnel', 'retention'='10 ans (obligation comptable)', 'upstream'='bronze.kafka_raw');
ALTER TABLE silver.orders ALTER COLUMN `id` COMMENT 'Identifiant commande';
ALTER TABLE silver.orders ALTER COLUMN `user_key` COMMENT 'Client pseudonymisé';
ALTER TABLE silver.orders ALTER COLUMN `session_id` COMMENT 'Session ayant créé la commande';
ALTER TABLE silver.orders ALTER COLUMN `status` COMMENT 'en attente de paiement, payée, paiement refusé';
ALTER TABLE silver.orders ALTER COLUMN `total` COMMENT 'Montant total (MAD)';
ALTER TABLE silver.orders ALTER COLUMN `payment_method` COMMENT 'Moyen de paiement';
ALTER TABLE silver.orders ALTER COLUMN `city` COMMENT 'Ville de livraison';
ALTER TABLE silver.orders ALTER COLUMN `created_at` COMMENT 'Création';
ALTER TABLE silver.orders ALTER COLUMN `updated_at` COMMENT 'Dernière mise à jour';
ALTER TABLE silver.orders ALTER COLUMN `_op` COMMENT 'Opération CDC (c, u, d, r)';
ALTER TABLE silver.orders ALTER COLUMN `_cdc_ts_ms` COMMENT 'Horodatage Debezium';
ALTER TABLE silver.orders ALTER COLUMN `_cdc_seq` COMMENT 'Ordre de la modification (partition*1e12 + offset)';
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.order_lines;
CREATE TABLE IF NOT EXISTS silver.order_lines USING DELTA LOCATION '/lake/silver/order_lines'
  COMMENT 'Lignes de commande (CDC), prix figés au moment de l''achat.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='interne', 'retention'='10 ans', 'upstream'='bronze.kafka_raw');
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.products;
CREATE TABLE IF NOT EXISTS silver.products USING DELTA LOCATION '/lake/silver/products'
  COMMENT 'Catalogue produits (CDC).'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='public', 'retention'='illimitée', 'upstream'='bronze.kafka_raw');
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.customers;
CREATE TABLE IF NOT EXISTS silver.customers USING DELTA LOCATION '/lake/silver/customers'
  COMMENT 'Clients pseudonymisés (sans nom ni e-mail), âge en tranche, consentement marketing.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='personnel', 'retention'='3 ans après la dernière commande', 'upstream'='bronze.kafka_raw');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.kpi_daily;
CREATE TABLE IF NOT EXISTS gold.kpi_daily USING DELTA LOCATION '/lake/gold/kpi_daily'
  COMMENT 'Indicateurs journaliers par catégorie (CA, commandes, échecs, conversion, panier moyen).'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.events');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.funnel_daily;
CREATE TABLE IF NOT EXISTS gold.funnel_daily USING DELTA LOCATION '/lake/gold/funnel_daily'
  COMMENT 'Entonnoir de conversion par jour, appareil et canal.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.events');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.sales_cube;
CREATE TABLE IF NOT EXISTS gold.sales_cube USING DELTA LOCATION '/lake/gold/sales_cube'
  COMMENT 'Cube OLAP Spark SQL (GROUP BY CUBE) mois x catégorie x paiement x appareil x ville.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.orders,silver.order_lines,silver.events');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.customer_profiles;
CREATE TABLE IF NOT EXISTS gold.customer_profiles USING DELTA LOCATION '/lake/gold/customer_profiles'
  COMMENT 'Profil RFM par client pseudonymisé et segment.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='personnel', 'retention'='3 ans', 'upstream'='silver.orders');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.session_features;
CREATE TABLE IF NOT EXISTS gold.session_features USING DELTA LOCATION '/lake/gold/session_features'
  COMMENT 'Features ML par session panier (point-in-time), cible = paiement réussi.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='personnel', 'retention'='24 mois', 'upstream'='silver.events');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.abandon_risk;
CREATE TABLE IF NOT EXISTS gold.abandon_risk USING DELTA LOCATION '/lake/gold/abandon_risk'
  COMMENT 'Score de risque d''abandon des paniers récents (modèle champion MLflow).'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='personnel', 'retention'='90 jours', 'upstream'='gold.session_features,silver.customers');
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.model_metrics;
CREATE TABLE IF NOT EXISTS gold.model_metrics USING DELTA LOCATION '/lake/gold/model_metrics'
  COMMENT 'Historique des métriques d''évaluation des modèles entraînés.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='gold.session_features');
