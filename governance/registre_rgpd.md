# Registre des traitements et mesures RGPD — ELAN

Cadre : RGPD (UE 2016/679) et loi marocaine 09-08 (CNDP).

## Données personnelles traitées

| Donnée | Où | Finalité | Base légale | Mesure |
|---|---|---|---|---|
| Nom, e-mail | `app.users` (OLTP), Bronze (CDC) | Compte, commandes | Contrat | Jamais en Silver/Gold ; Bronze masqué après 30 jours |
| Mot de passe | `app.users` | Authentification | Contrat | bcrypt (coût 12), colonne exclue du CDC Debezium |
| Identifiant client | Événements, commandes | Statistiques, ML | Intérêt légitime | Pseudonymisé en Silver : SHA-256 avec clé secrète (`PSEUDO_SECRET`, hors du lakehouse) |
| Ville, année de naissance | `app.users`, Silver | Segmentation | Intérêt légitime | Âge converti en tranche ; ville seule (pas d'adresse) |
| Comportement de navigation | Silver/Gold | Pilotage, prédiction d'abandon | Intérêt légitime (statistiques) ; consentement (relance) | Relance uniquement si `consent_marketing` |

## Droits des personnes

- **Accès et portabilité** : page Profil → export JSON (profil, commandes, traitements). Tracé dans `app.rgpd_requests`.
- **Opposition** : bouton de consentement marketing modifiable à tout moment.
- **Effacement** : page Profil → compte désactivé immédiatement ; `jobs/rgpd_erasure.py` (DAG Airflow) anonymise
  la base, supprime le client de Silver/Gold, dé-lie ses événements, purge Bronze, puis `VACUUM`.

## Sécurité

- Rôles PostgreSQL au moindre privilège : `app_user` (application), `spark_writer` (pipeline),
  `bi_reader` (Superset et Grafana : schéma `serving` seulement, aucune donnée nominative), `debezium` (réplication).
- Contrôle d'accès par rôle côté serveur dans l'application (`require_role`), verrouillage après 5 échecs de connexion.
- Journal d'audit (`app.audit_log`) : connexions, actions d'administration, demandes RGPD.
- Secrets dans `.env` (non versionné), `.env.example` fourni.

## Durées de conservation

Voir `governance/catalog.yaml` (champ `retention`), appliquées chaque nuit par `jobs/rgpd_retention.py`.
