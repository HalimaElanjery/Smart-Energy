# Contrat de données : table Silver `readings`

**Chemin** : `data/lakehouse/silver/readings` (Delta Lake, partitionnée par `month`)

| Colonne | Type | Signification |
|---|---|---|
| `lcl_id` | string | identifiant du foyer, pseudonymisé (ex. MAC000002) |
| `tariff` | string | `Std` (tarif fixe) ou `ToU` (tarif dynamique en 2013) |
| `ts` | timestamp | horodatage en temps continu, sans saut d'horloge (UTC/GMT probable, non démontré) ; fin de la demi-heure d'après la documentation de la version TU Delft |
| `kwh` | double | énergie consommée sur la demi-heure |
| `month` | string | `yyyy-MM`, colonne de partition (calculée sur `ts` tel que stocké) |
| `silver_processed_at` | timestamp | traçabilité du traitement |

## Contenu validé
- 167 811 461 lignes, 5 561 foyers (Std : 4 438, ToU : 1 123), 28 mois
- période : 2011-11-23 09:00:00 à 2014-02-28 00:00:00
- 0 doublon (foyer, horodatage), 0 kWh nul ou négatif, toutes les mesures sur la grille de 30 minutes
- kWh : min 0, max 10,76
- Bronze identique aux CSV (empreinte CRC32 sur 167 932 474 lignes)

## Fuseau des horodatages
Le 31/03/2013 (passage à l'heure d'été à Londres), les créneaux 01:00 et 01:30 existent pour environ
5 400 foyers, comme les jours voisins. Les horodatages ne sont donc **pas** en heure locale de Londres.
Pour toute variable d'heure du jour (profil horaire, pic du soir, période creuse, recommandations),
convertir avec `from_utc_timestamp(ts, 'Europe/London')`.

## Limites connues (à citer dans le rapport)
- **Aucune imputation** : les demi-heures manquantes restent absentes (0,27 % en moyenne, très concentrées sur quelques foyers).
- 5 foyers de la source n'ont aucune mesure valide et sont absents.
- Les foyers entrent dans l'essai à des dates différentes ; période la plus stable : octobre 2012 à février 2014.
- Les foyers `ToU` ont reçu des signaux de prix en 2013 (non modélisés ici).
- Données historiques : tout flux « temps réel » est un **rejeu simulé**.
