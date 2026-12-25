-- Généré par jobs/catalog.py : exécuté par le Spark Thrift Server au démarrage
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.payments;
CREATE TABLE IF NOT EXISTS silver.payments USING DELTA LOCATION '/lake/silver/payments'
  COMMENT 'Tentatives de paiement de la boutique ÉLAN, capturées par Debezium, montants convertis de centimes en MAD.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='interne', 'retention'='10 ans (obligation comptable)', 'upstream'='bronze.kafka_raw');
ALTER TABLE silver.payments ALTER COLUMN `id` COMMENT 'Identifiant du paiement';
ALTER TABLE silver.payments ALTER COLUMN `order_id` COMMENT 'Commande payée';
ALTER TABLE silver.payments ALTER COLUMN `status` COMMENT 'REUSSI ou ECHOUE';
ALTER TABLE silver.payments ALTER COLUMN `amount` COMMENT 'Montant (MAD)';
ALTER TABLE silver.payments ALTER COLUMN `created_at` COMMENT 'Date de la tentative';
ALTER TABLE silver.payments ALTER COLUMN `_op` COMMENT 'Opération CDC (c, u, d, r)';
ALTER TABLE silver.payments ALTER COLUMN `_cdc_ts_ms` COMMENT 'Horodatage Debezium';
ALTER TABLE silver.payments ALTER COLUMN `_cdc_seq` COMMENT 'Ordre de la modification (partition*1e12 + offset)';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.kpi_commerce_minute;
CREATE TABLE IF NOT EXISTS gold.kpi_commerce_minute USING DELTA LOCATION '/lake/gold/kpi_commerce_minute'
  COMMENT 'Indicateurs de la boutique ELAN, publiés vers elan_commerce.kpi_1min après le médaillon.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='180 jours', 'upstream'='silver.events');
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `window_start` COMMENT 'Début de la minute (UTC)';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `category` COMMENT 'Catégorie produit, ou « Toutes » pour le total';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `vues` COMMENT 'Pages produit vues';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `paniers` COMMENT 'Ajouts au panier';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `commandes` COMMENT 'Commandes créées';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `payees` COMMENT 'Paiements réussis';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `echecs` COMMENT 'Paiements refusés';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `sessions` COMMENT 'Sessions démarrées';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `ca` COMMENT 'Chiffre d''affaires encaissé (MAD)';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `logic_version` COMMENT 'Version de la logique métier (1 = tout le trafic, 2 = sans robots)';
ALTER TABLE gold.kpi_commerce_minute ALTER COLUMN `_batch_id` COMMENT 'Micro-lot Spark ayant écrit la ligne';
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
ALTER TABLE silver.order_lines ALTER COLUMN `order_id` COMMENT 'Commande';
ALTER TABLE silver.order_lines ALTER COLUMN `product_id` COMMENT 'Produit';
ALTER TABLE silver.order_lines ALTER COLUMN `name` COMMENT 'Libellé (vide pour la boutique, voir silver.products)';
ALTER TABLE silver.order_lines ALTER COLUMN `category` COMMENT 'Catégorie (vide pour la boutique, voir silver.products)';
ALTER TABLE silver.order_lines ALTER COLUMN `qty` COMMENT 'Quantité';
ALTER TABLE silver.order_lines ALTER COLUMN `unit_price` COMMENT 'Prix unitaire au moment de l''achat (MAD)';
ALTER TABLE silver.order_lines ALTER COLUMN `_op` COMMENT 'Opération CDC (c, u, d, r)';
ALTER TABLE silver.order_lines ALTER COLUMN `_cdc_ts_ms` COMMENT 'Horodatage Debezium';
ALTER TABLE silver.order_lines ALTER COLUMN `_cdc_seq` COMMENT 'Ordre de la modification (partition*1e12 + offset)';
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.products;
CREATE TABLE IF NOT EXISTS silver.products USING DELTA LOCATION '/lake/silver/products'
  COMMENT 'Catalogue produits (CDC).'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='public', 'retention'='illimitée', 'upstream'='bronze.kafka_raw');
ALTER TABLE silver.products ALTER COLUMN `id` COMMENT 'Identifiant produit';
ALTER TABLE silver.products ALTER COLUMN `name` COMMENT 'Libellé';
ALTER TABLE silver.products ALTER COLUMN `category` COMMENT 'Catégorie';
ALTER TABLE silver.products ALTER COLUMN `price` COMMENT 'Prix courant (MAD)';
ALTER TABLE silver.products ALTER COLUMN `active` COMMENT 'Produit en vente';
ALTER TABLE silver.products ALTER COLUMN `updated_at` COMMENT 'Dernière mise à jour';
ALTER TABLE silver.products ALTER COLUMN `_op` COMMENT 'Opération CDC (c, u, d, r)';
ALTER TABLE silver.products ALTER COLUMN `_cdc_ts_ms` COMMENT 'Horodatage Debezium';
ALTER TABLE silver.products ALTER COLUMN `_cdc_seq` COMMENT 'Ordre de la modification (partition*1e12 + offset)';
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.customers;
CREATE TABLE IF NOT EXISTS silver.customers USING DELTA LOCATION '/lake/silver/customers'
  COMMENT 'Clients pseudonymisés (sans nom ni e-mail), âge en tranche, consentement marketing.'
  TBLPROPERTIES ('layer'='silver', 'owner'='ingestion', 'classification'='personnel', 'retention'='3 ans après la dernière commande', 'upstream'='bronze.kafka_raw');
ALTER TABLE silver.customers ALTER COLUMN `user_key` COMMENT 'Client pseudonymisé';
ALTER TABLE silver.customers ALTER COLUMN `city` COMMENT 'Ville';
ALTER TABLE silver.customers ALTER COLUMN `age_band` COMMENT 'Tranche d''âge';
ALTER TABLE silver.customers ALTER COLUMN `consent_marketing` COMMENT 'Consentement marketing en vigueur';
ALTER TABLE silver.customers ALTER COLUMN `signup_ts` COMMENT 'Date d''inscription';
ALTER TABLE silver.customers ALTER COLUMN `is_deleted` COMMENT 'Compte supprimé';
ALTER TABLE silver.customers ALTER COLUMN `_cdc_seq` COMMENT 'Ordre de la modification (partition*1e12 + offset)';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.kpi_minute;
CREATE TABLE IF NOT EXISTS gold.kpi_minute USING DELTA LOCATION '/lake/gold/kpi_minute'
  COMMENT 'Indicateurs temps réel par minute et par catégorie, écrits par le flux Gold.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.events');
ALTER TABLE gold.kpi_minute ALTER COLUMN `window_start` COMMENT 'Début de la minute (UTC)';
ALTER TABLE gold.kpi_minute ALTER COLUMN `category` COMMENT 'Catégorie produit, ou « Toutes » pour le total';
ALTER TABLE gold.kpi_minute ALTER COLUMN `vues` COMMENT 'Pages produit vues';
ALTER TABLE gold.kpi_minute ALTER COLUMN `paniers` COMMENT 'Ajouts au panier';
ALTER TABLE gold.kpi_minute ALTER COLUMN `commandes` COMMENT 'Commandes créées';
ALTER TABLE gold.kpi_minute ALTER COLUMN `payees` COMMENT 'Paiements réussis';
ALTER TABLE gold.kpi_minute ALTER COLUMN `echecs` COMMENT 'Paiements refusés';
ALTER TABLE gold.kpi_minute ALTER COLUMN `sessions` COMMENT 'Sessions démarrées';
ALTER TABLE gold.kpi_minute ALTER COLUMN `ca` COMMENT 'Chiffre d''affaires encaissé (MAD)';
ALTER TABLE gold.kpi_minute ALTER COLUMN `logic_version` COMMENT 'Version de la logique métier (1 = tout le trafic, 2 = sans robots)';
ALTER TABLE gold.kpi_minute ALTER COLUMN `_batch_id` COMMENT 'Micro-lot Spark ayant écrit la ligne';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.kpi_minute_v2;
CREATE TABLE IF NOT EXISTS gold.kpi_minute_v2 USING DELTA LOCATION '/lake/gold/kpi_minute_v2'
  COMMENT 'Indicateurs par minute recalculés depuis le journal Kafka par le rejeu Kappa (logique v2, sans robots).'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='kafka:ecom.events');
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `window_start` COMMENT 'Début de la minute (UTC)';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `category` COMMENT 'Catégorie produit, ou « Toutes » pour le total';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `vues` COMMENT 'Pages produit vues';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `paniers` COMMENT 'Ajouts au panier';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `commandes` COMMENT 'Commandes créées';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `payees` COMMENT 'Paiements réussis';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `echecs` COMMENT 'Paiements refusés';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `sessions` COMMENT 'Sessions démarrées';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `ca` COMMENT 'Chiffre d''affaires encaissé (MAD)';
ALTER TABLE gold.kpi_minute_v2 ALTER COLUMN `logic_version` COMMENT 'Version de la logique métier (1 = tout le trafic, 2 = sans robots)';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.kpi_daily;
CREATE TABLE IF NOT EXISTS gold.kpi_daily USING DELTA LOCATION '/lake/gold/kpi_daily'
  COMMENT 'Indicateurs journaliers par catégorie (CA, commandes, échecs, conversion, panier moyen).'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.events');
ALTER TABLE gold.kpi_daily ALTER COLUMN `category` COMMENT 'Catégorie produit, ou « Toutes » pour le total';
ALTER TABLE gold.kpi_daily ALTER COLUMN `vues` COMMENT 'Pages produit vues';
ALTER TABLE gold.kpi_daily ALTER COLUMN `paniers` COMMENT 'Ajouts au panier';
ALTER TABLE gold.kpi_daily ALTER COLUMN `commandes` COMMENT 'Commandes créées';
ALTER TABLE gold.kpi_daily ALTER COLUMN `payees` COMMENT 'Paiements réussis';
ALTER TABLE gold.kpi_daily ALTER COLUMN `echecs` COMMENT 'Paiements refusés';
ALTER TABLE gold.kpi_daily ALTER COLUMN `sessions` COMMENT 'Sessions démarrées';
ALTER TABLE gold.kpi_daily ALTER COLUMN `ca` COMMENT 'Chiffre d''affaires encaissé (MAD)';
ALTER TABLE gold.kpi_daily ALTER COLUMN `logic_version` COMMENT 'Version de la logique métier (1 = tout le trafic, 2 = sans robots)';
ALTER TABLE gold.kpi_daily ALTER COLUMN `jour` COMMENT 'Jour (UTC)';
ALTER TABLE gold.kpi_daily ALTER COLUMN `tentatives` COMMENT 'Paiements réussis + refusés';
ALTER TABLE gold.kpi_daily ALTER COLUMN `taux_echec_pct` COMMENT 'Paiements refusés / tentatives (%)';
ALTER TABLE gold.kpi_daily ALTER COLUMN `conversion_pct` COMMENT 'Paiements réussis / sessions (%)';
ALTER TABLE gold.kpi_daily ALTER COLUMN `panier_moyen` COMMENT 'CA / paiements réussis (MAD)';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.funnel_daily;
CREATE TABLE IF NOT EXISTS gold.funnel_daily USING DELTA LOCATION '/lake/gold/funnel_daily'
  COMMENT 'Entonnoir de conversion par jour, appareil et canal.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.events');
ALTER TABLE gold.funnel_daily ALTER COLUMN `jour` COMMENT 'Jour (UTC)';
ALTER TABLE gold.funnel_daily ALTER COLUMN `device` COMMENT 'Appareil';
ALTER TABLE gold.funnel_daily ALTER COLUMN `traffic_source` COMMENT 'Canal d''acquisition';
ALTER TABLE gold.funnel_daily ALTER COLUMN `sessions` COMMENT 'Sessions';
ALTER TABLE gold.funnel_daily ALTER COLUMN `visites_produit` COMMENT 'Sessions ayant vu un produit';
ALTER TABLE gold.funnel_daily ALTER COLUMN `ajouts_panier` COMMENT 'Sessions ayant ajouté au panier';
ALTER TABLE gold.funnel_daily ALTER COLUMN `commandes` COMMENT 'Sessions ayant commandé';
ALTER TABLE gold.funnel_daily ALTER COLUMN `paiements` COMMENT 'Sessions ayant payé';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.sales_cube;
CREATE TABLE IF NOT EXISTS gold.sales_cube USING DELTA LOCATION '/lake/gold/sales_cube'
  COMMENT 'Cube OLAP Spark SQL (GROUP BY CUBE) mois x catégorie x paiement x appareil x ville.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='silver.orders,silver.order_lines,silver.products,silver.payments,silver.events');
ALTER TABLE gold.sales_cube ALTER COLUMN `mois` COMMENT 'Mois (AAAA-MM), ou « Tous »';
ALTER TABLE gold.sales_cube ALTER COLUMN `categorie` COMMENT 'Catégorie, ou « Toutes »';
ALTER TABLE gold.sales_cube ALTER COLUMN `moyen_paiement` COMMENT 'Moyen de paiement, ou « Tous »';
ALTER TABLE gold.sales_cube ALTER COLUMN `appareil` COMMENT 'Appareil, ou « Tous »';
ALTER TABLE gold.sales_cube ALTER COLUMN `ville` COMMENT 'Ville de livraison, ou « Toutes »';
ALTER TABLE gold.sales_cube ALTER COLUMN `niveau_agregation` COMMENT 'grouping_id Spark (0 = détail, 31 = total général)';
ALTER TABLE gold.sales_cube ALTER COLUMN `commandes` COMMENT 'Commandes distinctes';
ALTER TABLE gold.sales_cube ALTER COLUMN `commandes_payees` COMMENT 'Commandes payées';
ALTER TABLE gold.sales_cube ALTER COLUMN `commandes_refusees` COMMENT 'Commandes en attente après un paiement refusé';
ALTER TABLE gold.sales_cube ALTER COLUMN `chiffre_affaires` COMMENT 'CA des commandes payées (MAD)';
ALTER TABLE gold.sales_cube ALTER COLUMN `panier_moyen` COMMENT 'CA / commandes payées (MAD)';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.customer_profiles;
CREATE TABLE IF NOT EXISTS gold.customer_profiles USING DELTA LOCATION '/lake/gold/customer_profiles'
  COMMENT 'Profil RFM par client pseudonymisé et segment.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='personnel', 'retention'='3 ans', 'upstream'='silver.orders,silver.payments');
ALTER TABLE gold.customer_profiles ALTER COLUMN `user_key` COMMENT 'Client pseudonymisé';
ALTER TABLE gold.customer_profiles ALTER COLUMN `nb_commandes` COMMENT 'Nombre de commandes';
ALTER TABLE gold.customer_profiles ALTER COLUMN `nb_payees` COMMENT 'Commandes payées';
ALTER TABLE gold.customer_profiles ALTER COLUMN `montant_total` COMMENT 'Total payé (MAD)';
ALTER TABLE gold.customer_profiles ALTER COLUMN `panier_moyen` COMMENT 'Panier moyen payé (MAD)';
ALTER TABLE gold.customer_profiles ALTER COLUMN `taux_refus` COMMENT 'Part des commandes refusées';
ALTER TABLE gold.customer_profiles ALTER COLUMN `recence_jours` COMMENT 'Jours depuis la dernière commande';
ALTER TABLE gold.customer_profiles ALTER COLUMN `segment` COMMENT 'Fidèle, Actif, À relancer ou Inactif';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.session_features;
CREATE TABLE IF NOT EXISTS gold.session_features USING DELTA LOCATION '/lake/gold/session_features'
  COMMENT 'Features ML par session panier (point-in-time), cible = paiement réussi.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='personnel', 'retention'='24 mois', 'upstream'='silver.events');
ALTER TABLE gold.session_features ALTER COLUMN `session_id` COMMENT 'Session';
ALTER TABLE gold.session_features ALTER COLUMN `debut` COMMENT 'Début de session';
ALTER TABLE gold.session_features ALTER COLUMN `fin_navigation` COMMENT 'Dernier événement de navigation';
ALTER TABLE gold.session_features ALTER COLUMN `user_key` COMMENT 'Client pseudonymisé';
ALTER TABLE gold.session_features ALTER COLUMN `device` COMMENT 'Appareil';
ALTER TABLE gold.session_features ALTER COLUMN `traffic_source` COMMENT 'Canal d''acquisition';
ALTER TABLE gold.session_features ALTER COLUMN `nb_vues` COMMENT 'Pages produit vues';
ALTER TABLE gold.session_features ALTER COLUMN `nb_produits_distincts` COMMENT 'Produits distincts vus';
ALTER TABLE gold.session_features ALTER COLUMN `nb_ajouts` COMMENT 'Ajouts au panier';
ALTER TABLE gold.session_features ALTER COLUMN `nb_retraits` COMMENT 'Retraits du panier';
ALTER TABLE gold.session_features ALTER COLUMN `valeur_panier` COMMENT 'Valeur du panier (MAD)';
ALTER TABLE gold.session_features ALTER COLUMN `prix_max_panier` COMMENT 'Prix unitaire maximal ajouté (MAD)';
ALTER TABLE gold.session_features ALTER COLUMN `categorie_principale` COMMENT 'Catégorie la plus ajoutée';
ALTER TABLE gold.session_features ALTER COLUMN `label` COMMENT 'Cible, 1 si paiement réussi';
ALTER TABLE gold.session_features ALTER COLUMN `a_commande` COMMENT '1 si une commande a été créée (non utilisé par le modèle)';
ALTER TABLE gold.session_features ALTER COLUMN `duree_s` COMMENT 'Durée de navigation (s)';
ALTER TABLE gold.session_features ALTER COLUMN `heure` COMMENT 'Heure de début (UTC)';
ALTER TABLE gold.session_features ALTER COLUMN `jour_semaine` COMMENT 'Jour de la semaine (1 = dimanche)';
ALTER TABLE gold.session_features ALTER COLUMN `week_end` COMMENT '1 le samedi et le dimanche';
ALTER TABLE gold.session_features ALTER COLUMN `soiree` COMMENT '1 entre 19 h et 23 h';
ALTER TABLE gold.session_features ALTER COLUMN `connecte` COMMENT '1 si le client est identifié';
ALTER TABLE gold.session_features ALTER COLUMN `ratio_retrait` COMMENT 'Retraits / ajouts';
ALTER TABLE gold.session_features ALTER COLUMN `hist_sessions_panier` COMMENT 'Sessions panier antérieures du client';
ALTER TABLE gold.session_features ALTER COLUMN `jours_depuis_derniere_session` COMMENT 'Jours depuis la session précédente (-1 si aucune)';
ALTER TABLE gold.session_features ALTER COLUMN `hist_achats` COMMENT 'Achats antérieurs au début de la session';
ALTER TABLE gold.session_features ALTER COLUMN `hist_taux_achat` COMMENT 'Achats / sessions panier antérieures (-1 si aucune)';
ALTER TABLE gold.session_features ALTER COLUMN `label_mature` COMMENT 'Vrai si l''issue de la session est connue';
ALTER TABLE gold.session_features ALTER COLUMN `date_session` COMMENT 'Date de la session (partition)';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.abandon_risk;
CREATE TABLE IF NOT EXISTS gold.abandon_risk USING DELTA LOCATION '/lake/gold/abandon_risk'
  COMMENT 'Score de risque d''abandon des paniers récents (modèle champion MLflow).'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='personnel', 'retention'='90 jours', 'upstream'='gold.session_features,silver.customers');
ALTER TABLE gold.abandon_risk ALTER COLUMN `session_id` COMMENT 'Session';
ALTER TABLE gold.abandon_risk ALTER COLUMN `user_key` COMMENT 'Client pseudonymisé';
ALTER TABLE gold.abandon_risk ALTER COLUMN `date_session` COMMENT 'Date de la session';
ALTER TABLE gold.abandon_risk ALTER COLUMN `device` COMMENT 'Appareil';
ALTER TABLE gold.abandon_risk ALTER COLUMN `traffic_source` COMMENT 'Canal d''acquisition';
ALTER TABLE gold.abandon_risk ALTER COLUMN `categorie_principale` COMMENT 'Catégorie principale du panier';
ALTER TABLE gold.abandon_risk ALTER COLUMN `valeur_panier` COMMENT 'Valeur du panier (MAD)';
ALTER TABLE gold.abandon_risk ALTER COLUMN `nb_ajouts` COMMENT 'Ajouts au panier';
ALTER TABLE gold.abandon_risk ALTER COLUMN `proba_achat` COMMENT 'Probabilité d''achat prédite';
ALTER TABLE gold.abandon_risk ALTER COLUMN `risque_abandon` COMMENT '1 - probabilité d''achat';
ALTER TABLE gold.abandon_risk ALTER COLUMN `niveau_risque` COMMENT 'faible, moyen ou élevé';
ALTER TABLE gold.abandon_risk ALTER COLUMN `relance_autorisee` COMMENT 'Consentement marketing en vigueur';
ALTER TABLE gold.abandon_risk ALTER COLUMN `a_achete_reel` COMMENT 'Issue réelle connue';
CREATE DATABASE IF NOT EXISTS gold;
DROP TABLE IF EXISTS gold.model_metrics;
CREATE TABLE IF NOT EXISTS gold.model_metrics USING DELTA LOCATION '/lake/gold/model_metrics'
  COMMENT 'Historique des métriques d''évaluation des modèles entraînés.'
  TBLPROPERTIES ('layer'='gold', 'owner'='analytics', 'classification'='interne', 'retention'='illimitée', 'upstream'='gold.session_features');
ALTER TABLE gold.model_metrics ALTER COLUMN `modele` COMMENT 'Algorithme Spark MLlib';
ALTER TABLE gold.model_metrics ALTER COLUMN `run_id` COMMENT 'Exécution MLflow';
ALTER TABLE gold.model_metrics ALTER COLUMN `validation_auc_pr` COMMENT 'AUC PR sur validation (critère de choix)';
ALTER TABLE gold.model_metrics ALTER COLUMN `auc_roc` COMMENT 'AUC ROC sur test';
ALTER TABLE gold.model_metrics ALTER COLUMN `auc_pr` COMMENT 'AUC PR sur test';
ALTER TABLE gold.model_metrics ALTER COLUMN `accuracy` COMMENT 'Exactitude sur test';
ALTER TABLE gold.model_metrics ALTER COLUMN `f1` COMMENT 'F1 pondéré sur test';
ALTER TABLE gold.model_metrics ALTER COLUMN `rappel_achat` COMMENT 'Rappel de la classe achat';
ALTER TABLE gold.model_metrics ALTER COLUMN `precision_achat_1` COMMENT 'Précision de la classe achat';
ALTER TABLE gold.model_metrics ALTER COLUMN `champion` COMMENT 'Modèle retenu';
ALTER TABLE gold.model_metrics ALTER COLUMN `entraine_le` COMMENT 'Date d''entraînement';
ALTER TABLE gold.model_metrics ALTER COLUMN `training_source` COMMENT 'Périmètre des données d''entraînement';
