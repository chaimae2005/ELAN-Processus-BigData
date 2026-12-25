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
  silver_events["silver.events"] --> gold_kpi_minute["gold.kpi_minute"]
  kafka_ecom_events["kafka:ecom.events"] --> gold_kpi_minute_v2["gold.kpi_minute_v2"]
  silver_events["silver.events"] --> gold_kpi_daily["gold.kpi_daily"]
  silver_events["silver.events"] --> gold_funnel_daily["gold.funnel_daily"]
  silver_orders["silver.orders"] --> gold_sales_cube["gold.sales_cube"]
  silver_order_lines["silver.order_lines"] --> gold_sales_cube["gold.sales_cube"]
  silver_products["silver.products"] --> gold_sales_cube["gold.sales_cube"]
  silver_payments["silver.payments"] --> gold_sales_cube["gold.sales_cube"]
  silver_events["silver.events"] --> gold_sales_cube["gold.sales_cube"]
  silver_orders["silver.orders"] --> gold_customer_profiles["gold.customer_profiles"]
  silver_payments["silver.payments"] --> gold_customer_profiles["gold.customer_profiles"]
  silver_events["silver.events"] --> gold_session_features["gold.session_features"]
  gold_session_features["gold.session_features"] --> gold_abandon_risk["gold.abandon_risk"]
  silver_customers["silver.customers"] --> gold_abandon_risk["gold.abandon_risk"]
  gold_session_features["gold.session_features"] --> gold_model_metrics["gold.model_metrics"]
```

## `silver.payments`

Tentatives de paiement de la boutique ÉLAN, capturées par Debezium, montants convertis de centimes en MAD.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | interne |
| Rétention | 10 ans (obligation comptable) |
| Amont | bronze.kafka_raw |
| Lignes | 6,880 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `id` | string | Identifiant du paiement | — |
| `order_id` | string | Commande payée | — |
| `status` | string | REUSSI ou ECHOUE | — |
| `amount` | double | Montant (MAD) | — |
| `created_at` | timestamp | Date de la tentative | — |
| `_op` | string | Opération CDC (c, u, d, r) | — |
| `_cdc_ts_ms` | bigint | Horodatage Debezium | — |
| `_cdc_seq` | bigint | Ordre de la modification (partition*1e12 + offset) | — |

## `gold.kpi_commerce_minute`

Indicateurs de la boutique ELAN, publiés vers elan_commerce.kpi_1min après le médaillon.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | 180 jours |
| Amont | silver.events |
| Lignes | 147,878 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `window_start` | timestamp | Début de la minute (UTC) | — |
| `category` | string | Catégorie produit, ou « Toutes » pour le total | — |
| `vues` | bigint | Pages produit vues | — |
| `paniers` | bigint | Ajouts au panier | — |
| `commandes` | bigint | Commandes créées | — |
| `payees` | bigint | Paiements réussis | — |
| `echecs` | bigint | Paiements refusés | — |
| `sessions` | bigint | Sessions démarrées | — |
| `ca` | double | Chiffre d'affaires encaissé (MAD) | — |
| `logic_version` | int | Version de la logique métier (1 = tout le trafic, 2 = sans robots) | — |
| `_batch_id` | int | Micro-lot Spark ayant écrit la ligne | — |

## `bronze.kafka_raw`

Messages Kafka bruts (événements web et CDC Debezium), sans transformation ni perte.

| Propriété | Valeur |
|---|---|
| Couche | bronze |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel_direct |
| Rétention | 180 jours ; messages pg.app.users et commerce.public.users masqués après 30 jours (job rgpd_retention) |
| Amont | kafka:ecom.events, kafka:commerce.public.users, kafka:commerce.public.products, kafka:commerce.public.orders, kafka:commerce.public.order_lines, kafka:commerce.public.payments, kafka:pg.app.users, kafka:pg.app.products, kafka:pg.app.orders, kafka:pg.app.order_lines |
| Lignes | 397,272 |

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
| Lignes | 302,360 |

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
| Lignes | 1,255 |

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
| Lignes | 7,703 |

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
| Lignes | 9,479 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `order_id` | string | Commande | — |
| `product_id` | string | Produit | — |
| `name` | string | Libellé (vide pour la boutique, voir silver.products) | — |
| `category` | string | Catégorie (vide pour la boutique, voir silver.products) | — |
| `qty` | int | Quantité | — |
| `unit_price` | double | Prix unitaire au moment de l'achat (MAD) | — |
| `_op` | string | Opération CDC (c, u, d, r) | — |
| `_cdc_ts_ms` | bigint | Horodatage Debezium | — |
| `_cdc_seq` | bigint | Ordre de la modification (partition*1e12 + offset) | — |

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

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `id` | string | Identifiant produit | — |
| `name` | string | Libellé | — |
| `category` | string | Catégorie | — |
| `price` | double | Prix courant (MAD) | — |
| `active` | boolean | Produit en vente | — |
| `updated_at` | timestamp | Dernière mise à jour | — |
| `_op` | string | Opération CDC (c, u, d, r) | — |
| `_cdc_ts_ms` | bigint | Horodatage Debezium | — |
| `_cdc_seq` | bigint | Ordre de la modification (partition*1e12 + offset) | — |

## `silver.customers`

Clients pseudonymisés (sans nom ni e-mail), âge en tranche, consentement marketing.

| Propriété | Valeur |
|---|---|
| Couche | silver |
| Propriétaire | Rôle 1 — ingestion, lakehouse et qualité |
| Classification | personnel |
| Rétention | 3 ans après la dernière commande |
| Amont | bronze.kafka_raw |
| Lignes | 6,523 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `user_key` | string | Client pseudonymisé | personnel |
| `city` | string | Ville | personnel |
| `age_band` | string | Tranche d'âge | personnel |
| `consent_marketing` | boolean | Consentement marketing en vigueur | — |
| `signup_ts` | timestamp | Date d'inscription | — |
| `is_deleted` | boolean | Compte supprimé | — |
| `_cdc_seq` | bigint | Ordre de la modification (partition*1e12 + offset) | — |

## `gold.kpi_minute`

Indicateurs temps réel par minute et par catégorie, écrits par le flux Gold.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.events |
| Lignes | 155,345 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `window_start` | timestamp | Début de la minute (UTC) | — |
| `category` | string | Catégorie produit, ou « Toutes » pour le total | — |
| `vues` | bigint | Pages produit vues | — |
| `paniers` | bigint | Ajouts au panier | — |
| `commandes` | bigint | Commandes créées | — |
| `payees` | bigint | Paiements réussis | — |
| `echecs` | bigint | Paiements refusés | — |
| `sessions` | bigint | Sessions démarrées | — |
| `ca` | double | Chiffre d'affaires encaissé (MAD) | — |
| `logic_version` | int | Version de la logique métier (1 = tout le trafic, 2 = sans robots) | — |
| `_batch_id` | int | Micro-lot Spark ayant écrit la ligne | — |

## `gold.kpi_minute_v2`

Indicateurs par minute recalculés depuis le journal Kafka par le rejeu Kappa (logique v2, sans robots).

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | kafka:ecom.events |
| Lignes | 144,921 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `window_start` | timestamp | Début de la minute (UTC) | — |
| `category` | string | Catégorie produit, ou « Toutes » pour le total | — |
| `vues` | bigint | Pages produit vues | — |
| `paniers` | bigint | Ajouts au panier | — |
| `commandes` | bigint | Commandes créées | — |
| `payees` | bigint | Paiements réussis | — |
| `echecs` | bigint | Paiements refusés | — |
| `sessions` | bigint | Sessions démarrées | — |
| `ca` | double | Chiffre d'affaires encaissé (MAD) | — |
| `logic_version` | int | Version de la logique métier (1 = tout le trafic, 2 = sans robots) | — |

## `gold.kpi_daily`

Indicateurs journaliers par catégorie (CA, commandes, échecs, conversion, panier moyen).

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.events |
| Lignes | 192 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `category` | string | Catégorie produit, ou « Toutes » pour le total | — |
| `vues` | bigint | Pages produit vues | — |
| `paniers` | bigint | Ajouts au panier | — |
| `commandes` | bigint | Commandes créées | — |
| `payees` | bigint | Paiements réussis | — |
| `echecs` | bigint | Paiements refusés | — |
| `sessions` | bigint | Sessions démarrées | — |
| `ca` | double | Chiffre d'affaires encaissé (MAD) | — |
| `logic_version` | int | Version de la logique métier (1 = tout le trafic, 2 = sans robots) | — |
| `jour` | date | Jour (UTC) | — |
| `tentatives` | bigint | Paiements réussis + refusés | — |
| `taux_echec_pct` | double | Paiements refusés / tentatives (%) | — |
| `conversion_pct` | double | Paiements réussis / sessions (%) | — |
| `panier_moyen` | double | CA / paiements réussis (MAD) | — |

## `gold.funnel_daily`

Entonnoir de conversion par jour, appareil et canal.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.events |
| Lignes | 496 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `jour` | date | Jour (UTC) | — |
| `device` | string | Appareil | — |
| `traffic_source` | string | Canal d'acquisition | — |
| `sessions` | bigint | Sessions | — |
| `visites_produit` | bigint | Sessions ayant vu un produit | — |
| `ajouts_panier` | bigint | Sessions ayant ajouté au panier | — |
| `commandes` | bigint | Sessions ayant commandé | — |
| `paiements` | bigint | Sessions ayant payé | — |

## `gold.sales_cube`

Cube OLAP Spark SQL (GROUP BY CUBE) mois x catégorie x paiement x appareil x ville.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | silver.orders, silver.order_lines, silver.products, silver.payments, silver.events |
| Lignes | 2,846 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `mois` | string | Mois (AAAA-MM), ou « Tous » | — |
| `categorie` | string | Catégorie, ou « Toutes » | — |
| `moyen_paiement` | string | Moyen de paiement, ou « Tous » | — |
| `appareil` | string | Appareil, ou « Tous » | — |
| `ville` | string | Ville de livraison, ou « Toutes » | — |
| `niveau_agregation` | bigint | grouping_id Spark (0 = détail, 31 = total général) | — |
| `commandes` | bigint | Commandes distinctes | — |
| `commandes_payees` | bigint | Commandes payées | — |
| `commandes_refusees` | bigint | Commandes en attente après un paiement refusé | — |
| `chiffre_affaires` | double | CA des commandes payées (MAD) | — |
| `panier_moyen` | double | CA / commandes payées (MAD) | — |

## `gold.customer_profiles`

Profil RFM par client pseudonymisé et segment.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | personnel |
| Rétention | 3 ans |
| Amont | silver.orders, silver.payments |
| Lignes | 1,482 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `user_key` | string | Client pseudonymisé | personnel |
| `nb_commandes` | bigint | Nombre de commandes | — |
| `nb_payees` | bigint | Commandes payées | — |
| `montant_total` | double | Total payé (MAD) | — |
| `panier_moyen` | double | Panier moyen payé (MAD) | — |
| `taux_refus` | double | Part des commandes refusées | — |
| `recence_jours` | int | Jours depuis la dernière commande | — |
| `segment` | string | Fidèle, Actif, À relancer ou Inactif | — |

## `gold.session_features`

Features ML par session panier (point-in-time), cible = paiement réussi.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | personnel |
| Rétention | 24 mois |
| Amont | silver.events |
| Lignes | 13,825 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `session_id` | string | Session | — |
| `debut` | timestamp | Début de session | — |
| `fin_navigation` | timestamp | Dernier événement de navigation | — |
| `user_key` | string | Client pseudonymisé | personnel |
| `device` | string | Appareil | — |
| `traffic_source` | string | Canal d'acquisition | — |
| `nb_vues` | bigint | Pages produit vues | — |
| `nb_produits_distincts` | bigint | Produits distincts vus | — |
| `nb_ajouts` | bigint | Ajouts au panier | — |
| `nb_retraits` | bigint | Retraits du panier | — |
| `valeur_panier` | double | Valeur du panier (MAD) | — |
| `prix_max_panier` | double | Prix unitaire maximal ajouté (MAD) | — |
| `categorie_principale` | string | Catégorie la plus ajoutée | — |
| `label` | int | Cible, 1 si paiement réussi | — |
| `a_commande` | int | 1 si une commande a été créée (non utilisé par le modèle) | — |
| `duree_s` | bigint | Durée de navigation (s) | — |
| `heure` | int | Heure de début (UTC) | — |
| `jour_semaine` | int | Jour de la semaine (1 = dimanche) | — |
| `week_end` | int | 1 le samedi et le dimanche | — |
| `soiree` | int | 1 entre 19 h et 23 h | — |
| `connecte` | int | 1 si le client est identifié | — |
| `ratio_retrait` | double | Retraits / ajouts | — |
| `hist_sessions_panier` | bigint | Sessions panier antérieures du client | — |
| `jours_depuis_derniere_session` | int | Jours depuis la session précédente (-1 si aucune) | — |
| `hist_achats` | bigint | Achats antérieurs au début de la session | — |
| `hist_taux_achat` | double | Achats / sessions panier antérieures (-1 si aucune) | — |
| `label_mature` | boolean | Vrai si l'issue de la session est connue | — |
| `date_session` | date | Date de la session (partition) | — |

## `gold.abandon_risk`

Score de risque d'abandon des paniers récents (modèle champion MLflow).

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | personnel |
| Rétention | 90 jours |
| Amont | gold.session_features, silver.customers |
| Lignes | 1,068 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `session_id` | string | Session | — |
| `user_key` | string | Client pseudonymisé | personnel |
| `date_session` | date | Date de la session | — |
| `device` | string | Appareil | — |
| `traffic_source` | string | Canal d'acquisition | — |
| `categorie_principale` | string | Catégorie principale du panier | — |
| `valeur_panier` | double | Valeur du panier (MAD) | — |
| `nb_ajouts` | bigint | Ajouts au panier | — |
| `proba_achat` | double | Probabilité d'achat prédite | — |
| `risque_abandon` | double | 1 - probabilité d'achat | — |
| `niveau_risque` | string | faible, moyen ou élevé | — |
| `relance_autorisee` | boolean | Consentement marketing en vigueur | — |
| `a_achete_reel` | int | Issue réelle connue | — |

## `gold.model_metrics`

Historique des métriques d'évaluation des modèles entraînés.

| Propriété | Valeur |
|---|---|
| Couche | gold |
| Propriétaire | Rôle 2 — analytics et ML |
| Classification | interne |
| Rétention | illimitée |
| Amont | gold.session_features |
| Lignes | 36 |

| Colonne | Type | Description | Classification |
|---|---|---|---|
| `modele` | string | Algorithme Spark MLlib | — |
| `run_id` | string | Exécution MLflow | — |
| `validation_auc_pr` | double | AUC PR sur validation (critère de choix) | — |
| `auc_roc` | double | AUC ROC sur test | — |
| `auc_pr` | double | AUC PR sur test | — |
| `accuracy` | double | Exactitude sur test | — |
| `f1` | double | F1 pondéré sur test | — |
| `rappel_achat` | double | Rappel de la classe achat | — |
| `precision_achat_1` | double | Précision de la classe achat | — |
| `champion` | boolean | Modèle retenu | — |
| `entraine_le` | timestamp | Date d'entraînement | — |
| `training_source` | string | Périmètre des données d'entraînement | — |
