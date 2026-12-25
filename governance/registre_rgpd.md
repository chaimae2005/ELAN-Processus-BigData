# Registre des traitements et mesures RGPD — ELAN

Cadre : RGPD (UE 2016/679) et loi marocaine 09-08 (CNDP).

## Données personnelles traitées

| Donnée | Où | Finalité | Base légale | Mesure |
|---|---|---|---|---|
| Nom, e-mail | `public.users` (base `elan_commerce`), Kafka et Bronze (CDC) | Compte, commandes | Contrat | Jamais en Silver/Gold ; Bronze masqué après 30 jours ; topic Kafka compacté |
| Mot de passe | `public.users` | Authentification | Contrat | bcrypt (coût 12), colonne exclue du CDC Debezium |
| Identifiant client | Événements, commandes | Statistiques, ML | Intérêt légitime | Pseudonymisé en Silver : SHA-256 avec clé secrète (`PSEUDO_SECRET`, hors du lakehouse) |
| Ville, année de naissance | `public.users`, Silver | Segmentation | Intérêt légitime | Âge converti en tranche ; ville seule (pas d'adresse) |
| Type d'appareil, canal d'arrivée | Événements | Statistiques, ML | Intérêt légitime | Seule la catégorie est gardée (mobile, desktop…), ni navigateur complet, ni adresse IP, ni URL de provenance |
| Comportement de navigation | Silver/Gold | Pilotage, prédiction d'abandon | Intérêt légitime (statistiques) ; consentement (relance) | Relance uniquement si `consent_marketing` |

## Droits des personnes

- **Accès et portabilité** : page Confidentialité de la boutique → export JSON (compte, préférences, commandes, paiements).
- **Opposition** : consentement marketing modifiable à tout moment, vérifié dans la base au moment du scoring.
- **Effacement** : page Confidentialité → compte désactivé immédiatement et demande tracée dans `public.rgpd_requests`.
  Le job `jobs/rgpd_erasure.py` s'exécute chaque nuit, **même si le ML ou la qualité a échoué** :
  1. anonymisation du compte dans PostgreSQL ;
  2. suppression du client dans Silver et Gold, dé-liaison de ses événements et commandes ;
  3. suppression de ses messages nominatifs dans Bronze, avec un second passage pour les messages en retard ;
  4. `VACUUM` des fichiers Delta de plus de 7 jours.

### Délais réels d'effacement

| Emplacement | Mécanisme | Délai maximal visé |
|---|---|---|
| PostgreSQL, Silver, Gold, Bronze (données courantes) | Job d'effacement | 1 jour |
| Anciennes versions des fichiers Delta | `VACUUM` (168 h) | environ 8 jours |
| Topics Kafka `*.users` | Compactage : le message anonymisé remplace les précédents | environ 1 jour, 30 jours au plus tard |
| Topic `ecom.events` | Aucun nom ni e-mail ; l'identifiant n'est plus rattachable au compte anonymisé | 90 jours |

La table `users` utilise `REPLICA IDENTITY DEFAULT` : l'anonymisation ne republie donc pas l'ancien nom dans le CDC.

## Sécurité

- Rôles PostgreSQL au moindre privilège : `app_user` (application), `spark_writer` (pipeline),
  `bi_reader` (Superset et Grafana : schéma `serving` seulement, aucune donnée nominative), `debezium` (réplication).
- Contrôle d'accès par rôle côté serveur ; compte bloqué 15 minutes après 5 échecs de connexion (boutique et espace pro).
- Journal d'audit (`public.audit_log`) : connexions, actions d'administration, demandes RGPD.
- Secrets dans `.env` (non versionné), `.env.example` fourni.

## Durées de conservation

Voir `governance/catalog.yaml` (champ `retention`), appliquées chaque nuit par `jobs/rgpd_retention.py`.
