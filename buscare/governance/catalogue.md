# Catalogue de données, lignage et RGPD

## Jeux de données
| Table | Couche | Contenu | Données personnelles | Conservation visée |
| --- | --- | --- | --- | --- |
| bronze/events | Bronze | Messages Kafka bruts (télémétrie, CDC) | pseudonyme conducteur, GPS | 90 jours |
| silver/telemetry | Silver | Mesures typées, dédupliquées | pseudonyme conducteur, GPS | 90 jours |
| silver/quarantine | Silver | Messages rejetés et raison | idem | 30 jours |
| silver/pannes, silver/ordres | Silver | Maintenance issue du CDC | aucune (technicien exclu) | 5 ans |
| gold/hourly, gold/features | Gold | Agrégats par bus et par heure | aucune | 2 ans |
| gold.* (PostgreSQL) | Restitution | Cube, KPI, alertes, positions des bus | GPS du véhicule | 2 ans |

Les durées Bronze/Silver/Gold sont des cibles : aucune purge automatique n'est programmée.
Seule la rétention Kafka (30 jours) est appliquée.

## Lignage
simulateur -> Kafka bus.telemetry -> bronze -> silver -> gold/hourly -> gold/features -> modèle -> alertes
PostgreSQL (pannes, ordres) -> Debezium -> Kafka cdc.* -> bronze -> silver -> gold (labels, KPI)

## Mesures en place
- Pseudonymisation HMAC-SHA256 avant Kafka ; le sel est dans `.env`, hors Git.
- Colonne `technicien` exclue du CDC.
- Rôle `bi_reader` en lecture seule sur le schéma `gold`.
- Ports publiés sur 127.0.0.1 uniquement.
- Effacement : `pipeline/rgpd_erase.py`.

## Limites (démonstration locale)
- Pas de TLS entre les services ; mots de passe par défaut à remplacer.
- MinIO utilisé avec le compte racine.
