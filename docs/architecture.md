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

## Pourquoi Kappa plutôt que Lambda

| Critère | Lambda | Kappa (choix retenu) |
|---|---|---|
| Nature des données ÉLAN | Utile si un gros historique arrive par fichiers | Clics, commandes et paiements naissent déjà sous forme de flux |
| Logique métier | Deux codes, batch et temps réel, à garder identiques | Une seule logique dans `jobs/common/transforms.py` |
| Correction d'une règle | Modifier deux chemins puis les réconcilier | Modifier une fonction puis rejouer le journal Kafka |
| Exploitation sur un poste | Deux chaînes à faire tourner | Une chaîne, compatible avec Docker Compose |

Les agrégats journaliers, le cube et le ML sont calculés par Airflow à partir de Silver. Ce n'est pas
une couche batch Lambda : ils ne relisent aucune autre source et réutilisent les mêmes fonctions
que le flux. Silver reste alimentée uniquement par Kafka.

### Limites et réponses

| Limite | Réponse dans le projet |
|---|---|
| Le rejeu est borné par la rétention de Kafka (90 jours pour `ecom.events`) | Bronze garde les messages bruts 180 jours |
| Rejouer tout le journal coûte du calcul | Rejeu manuel, comparaison des versions avant toute bascule |
| Le rejeu porte sur les événements web, pas sur le CDC | Bronze conserve le CDC brut avec offsets |
| La boutique écrit dans PostgreSQL puis dans Kafka, sans transaction commune | Le CDC sert de référence et une réconciliation des paiements est contrôlée par Airflow |
| Peu de mémoire en mode Demo : un flux peut se bloquer | Avancement surveillé : signalé après 5 minutes sans progrès, relancé au dernier point de contrôle après 20 minutes |
| Un seul broker Kafka, sans réplication | Acceptable en local ; trois brokers seraient nécessaires en production |

## Deux sources, un seul lakehouse

| Source | Base | Rôle |
|---|---|---|
| Boutique ÉLAN | `elan_commerce.public` | Source métier : elle alimente les KPI, le cube, le ML et les tableaux de bord |
| Jeu synthétique d'origine | `ecommerce.app` | Seconde source CDC, qui montre que le lakehouse accepte plusieurs producteurs |

Les identifiants de la boutique sont préfixés `ELAN-` et ses clients sont négatifs avant pseudonymisation :
les deux sources ne se mélangent pas. `BUSINESS_SOURCE=commerce` limite la couche Gold à la boutique.

## Fonctionnement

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
