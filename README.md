# ÉLAN — Processus décisionnel Big Data

Plateforme décisionnelle e-commerce : boutique, suivi des ventes, cube analytique,
prédiction d'abandon du panier et gouvernance des données.

## Démarrage

Ouvrir Docker Desktop, puis lancer **LANCER.bat**.

| Interface | Adresse |
|---|---|
| Boutique | http://localhost:8000 |
| Dashboard et administration | http://localhost:8501 |
| Airflow | http://localhost:8080 |
| MLflow | http://localhost:5000 |
| Superset | http://localhost:8088/superset/dashboard/elan/ |
| Grafana | http://localhost:3000 |

Administrateur : `admin@elan.ma` / `Admin@2026`.
Commercial : `commercial@elan.ma` / `Commercial@2026`.
Les clients s'inscrivent dans la boutique. Les paiements sont simulés.
Les secrets des services sont configurés dans `.env`, à partir de `.env.example`.

| Fichier à lancer | Rôle |
|---|---|
| `LANCER.bat` | Démarre la plateforme |
| `CHARGER_HISTORIQUE.bat` | Ajoute 30 jours de données synthétiques, une seule fois |
| `TRAFIC_DIRECT.bat` | Simule des clients en direct pendant 30 minutes |
| `SCENARIO_ECHECS_PAIEMENT.bat` | Provoque un pic de refus (alerte AL-01) |
| `ARRETER.bat` | Arrête les services en conservant les données |

```powershell
.\lancer.ps1 -Mode Demo
.\lancer.ps1 -Historique                                  # 30 jours x 1000 sessions
.\lancer.ps1 -Historique -Jours 60 -SessionsParJour 6000   # gros volume, mode Complet
.\lancer.ps1 -Mode Complet -Rebuild
```

Le mode Demo utilise Spark local pour une machine disposant de 8 Go pour Docker.
Le mode Complet configure deux workers Spark et demande 12 à 16 Go pour Docker.

## Architecture Kappa et médaillon

La boutique et le CDC PostgreSQL alimentent Kafka. Debezium capture `users`,
`products`, `orders`, `order_lines` et `payments` dans les topics `commerce.public.*`.
Les événements web utilisent `ecom.events`.

- **Bronze Delta** : journal brut, source et horodatage d'ingestion.
- **Silver Delta** : parsing, qualité Great Expectations, déduplication, quarantaine et pseudonymisation.
- **Gold Delta** : indicateurs métier, cube Spark SQL et features ML.
- **MLlib / MLflow** : entraînement, évaluation temporelle, registre et scoring.
- **Airflow** : orchestration de la chaîne, rafraîchissement et maintenance.
- **Streamlit / Superset / Grafana** : pilotage commercial et monitoring.

Le choix de Kappa, sa comparaison avec Lambda et ses limites sont dans `docs/architecture.md`.
Le DAG `elan_rejeu_kappa` compare deux logiques sur le même journal Kafka.
Les droits sont séparés entre application, ingestion, traitement et lecture BI.
Le client dispose du consentement marketing, de l'export et d'une demande d'effacement.

## Code

- `commerce/boutique/` : API FastAPI et site HTML/CSS/JavaScript.
- `commerce/webapp/` : dashboard Streamlit, administration et pages Big Data.
- `jobs/` : streaming, cube, features, modèles, rejeu et gouvernance.
- `generator/commerce_history.py` et `commerce_live.py` : historique et trafic en direct de la boutique.
- `generator/generator.py` : modèle de comportement client, commun aux deux.
- `governance/` : catalogue, classifications, rétention et lignage.
- `docker/` et fichiers Compose : déploiement local.
- `tests/` : tests automatiques (`python -m pytest tests`) et contrôles à lancer sur la plateforme.

Le projet utilise des données synthétiques. Les mécanismes RGPD sont ceux d'un
prototype académique et ne constituent pas une certification juridique.
