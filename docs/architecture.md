# ÉLAN — Architecture Kappa et médaillon

```mermaid
flowchart LR
    Boutique[Boutique ÉLAN] --> DB[(PostgreSQL commerce)]
    Boutique --> Kafka
    DB --> Debezium --> Kafka
    Kafka --> Bronze[Bronze Delta] --> Silver[Silver Delta] --> Gold[Gold Delta]
    Qualite[Great Expectations] --- Silver
    Gold --> Cube[Spark SQL : cube]
    Gold --> ML[Spark MLlib et MLflow]
    Gold --> Serving[(PostgreSQL : serving)]
    Serving --> Dashboard[Streamlit et Superset]
    Serving --> Grafana[Grafana et Prometheus]
    Airflow -.-> Gold
    Airflow -.-> ML
```

Le journal Kafka contient les événements web `ecom.events` et les changements
transactionnels capturés dans `commerce.public.*`.

- **Bronze** conserve les messages bruts, les offsets et l'horodatage d'ingestion.
- **Silver** applique le parsing, les contrôles de qualité, la déduplication,
  la quarantaine et la pseudonymisation des identifiants client.
- **Gold** contient les KPI, le cube analytique, les features et les scores ML.

Les transformations métier de `jobs/common/` sont partagées entre streaming,
calculs batch et rejeu. `elan_rejeu_kappa` relit le même journal avec deux logiques :
la seconde exclut le trafic identifié comme robot. Les résultats de comparaison
sont consultables dans la page Plateforme Big Data.

Airflow orchestre la chaîne et les opérations de gouvernance. MLflow conserve les
expériences et le registre de modèles. Le dashboard présente les indicateurs métier,
et Grafana affiche la santé des flux, les retards et les métriques des services.

Le mode Demo regroupe les trois couches dans une JVM Spark locale pour limiter la
RAM. Le mode Complet configure un master et deux workers. La rétention de Kafka
borne l'historique rejouable ; la rétention Delta et les demandes RGPD sont gérées
par les jobs dédiés. Les volumes Docker portent les données persistantes.
