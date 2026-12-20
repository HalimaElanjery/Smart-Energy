# Contrat de données : couche Gold (`data/lakehouse/gold/`)

## 1. Architecture et traçabilité Lambda
- **Voie Batch** (`data/lakehouse/gold/batch/`) : agrégations de référence sur l'historique complet `silver/readings` (`167 811 461` lignes, `2011-11-23 09:00:00` → `2014-02-28 00:00:00`, `data_source = "BATCH"`).
- **Voie Streaming** (`data/lakehouse/gold/stream/`) : agrégations issues du **rejeu simulé** `silver/readings_stream` (`483 614` lignes, `2014-02-26 00:00:00` → `2014-02-28 00:00:00`, `data_source = "REPLAY_SIMULATION"`). Ce flux n'est **pas** issu de compteurs en direct : il rejoue des relevés historiques depuis Kafka (`se.readings`).
- **Module partagé** : [src/data_engineering/gold_transforms.py](../src/data_engineering/gold_transforms.py) — aucune duplication de formule entre Batch et Streaming.
- **Idempotence** : écriture initiale (`WRITE`) puis mises à jour incrémentales via `Delta MERGE` sur les clés naturelles (`merge_gold_table()`), sans `overwrite`.

## 2. Convention temporelle vérifiée
- Configuration Spark : `spark.sql.session.timeZone = UTC`.
- Preuve empirique (`logs/verify_ts_convention.log`) : aucune discontinuité au passage à l'heure d'été (`2013-03-31` : `48` créneaux) ni créneau doublé au passage à l'heure d'hiver (`2013-10-27` : `48` créneaux). Les horodatages `ts` sont en temps continu UTC.
- `daily_consumption` et `monthly_consumption` conservent le référentiel **UTC** pour aligner exactement leurs sommes avec la partition `month` (`yyyy-MM`) de Silver.
- `hourly_peak_indicators` convertit explicitement `ts` vers l'heure locale de Londres via `from_utc_timestamp(ts, 'Europe/London')`.

## 3. Règles de calcul et schémas des 5 tables

> **Règle de moyenne** : toutes les moyennes sont calculées à partir des sommes (`total_kwh`) et des effectifs (`n_measures` ou `n_households`), jamais comme moyenne de moyennes pré-agrégées.

### A. `daily_consumption`
- **Objectif métier** : suivi quotidien de la charge totale, du nombre de foyers actifs et de la consommation moyenne.
- **Clé naturelle (`MERGE`)** : `reading_date` (non partitionnée ; Batch `829` lignes, Streaming `3` lignes).
- **Schéma** : `reading_date` (date), `n_households` (long), `n_measures` (long), `total_kwh` (double), `n_distinct_slots` (int), `avg_kwh_per_measure` (double), `avg_kwh_per_household` (double), `is_partial_period` (boolean), `data_source` (string), `gold_processed_at` (timestamp).
- **Formules & périodes partielles** : `avg_kwh_per_measure = total_kwh / n_measures`, `avg_kwh_per_household = total_kwh / n_households`, `is_partial_period = (n_distinct_slots < 48)` (`2011-11-23` : `30` créneaux ; `2014-02-28` : `1` créneau `00:00:00`).

### B. `monthly_consumption`
- **Objectif métier** : pilotage mensuel et saisonnalité avec variation mois sur mois (*MoM*).
- **Clé naturelle (`MERGE`)** : `month` (`yyyy-MM`, non partitionnée ; Batch `28` lignes, Streaming `1` ligne).
- **Schéma** : `month` (string), `n_households` (long), `n_measures` (long), `total_kwh` (double), `n_days_present` (int), `n_distinct_slots` (int), `expected_days_in_month` (int), `expected_slots_in_month` (int), `is_partial_period` (boolean), `avg_kwh_per_measure` (double), `avg_kwh_per_household` (double), `prev_month_total_kwh` (double), `mom_pct_change` (double), `data_source` (string), `gold_processed_at` (timestamp).
- **Formules & périodes partielles** : `expected_slots_in_month = expected_days_in_month * 48`, `mom_pct_change = 100 * (total_kwh - prev_month_total_kwh) / prev_month_total_kwh`, `is_partial_period = (n_distinct_slots < expected_slots_in_month)` (`2011-11` et `2014-02` en Batch ; `2014-02` en Streaming).

### C. `household_consumption`
- **Objectif métier** : profil agrégé par foyer et tarif (niveau de consommation, pic maximal, complétude d'historique).
- **Clé naturelle (`MERGE`)** : `(lcl_id, tariff)` (non partitionnée ; Batch `5 561` lignes, Streaming `4 994` lignes).
- **Schéma** : `lcl_id` (string), `tariff` (string), `n_measures` (long), `total_kwh` (double), `max_kwh` (double), `first_ts` (timestamp), `last_ts` (timestamp), `avg_kwh_per_measure` (double), `expected_slots` (long), `completeness_pct` (double), `is_partial_period` (boolean), `data_source` (string), `gold_processed_at` (timestamp).
- **Formules & trous** : `expected_slots = ((last_ts - first_ts) / 1800) + 1`, `completeness_pct = 100 * n_measures / expected_slots`, `is_partial_period = (n_measures < expected_slots)`.

### D. `tariff_analysis`
- **Objectif métier** : comparaison globale des comportements entre tarif fixe (`Std`) et tarif dynamique (`ToU`).
- **Clé naturelle (`MERGE`)** : `tariff` (non partitionnée ; `2` lignes).
- **Schéma** : `tariff` (string), `n_households` (long), `n_measures` (long), `total_kwh` (double), `max_kwh` (double), `avg_kwh_per_measure` (double), `avg_kwh_per_household` (double), `data_source` (string), `gold_processed_at` (timestamp).

### E. `hourly_peak_indicators`
- **Objectif métier** : cube analytique heure (heure de Londres) × jour de semaine × tarif et quantification des pointes du soir (`17h00–20h59`).
- **Clé naturelle (`MERGE`)** : `(hour_london, day_of_week_london, tariff)` (non partitionnée ; Batch `336` lignes = `2 × 7 × 24`, Streaming `98` lignes sur la fenêtre de 3 jours).
- **Schéma** : `hour_london` (int, `0..23`), `day_of_week_london` (int, `1=Lun..7=Dim`), `tariff` (string), `n_households` (long), `n_measures` (long), `total_kwh` (double), `max_kwh` (double), `avg_kwh_per_measure` (double), `is_weekend` (boolean), `is_peak_window` (boolean), `share_of_tariff_kwh_pct` (double), `peak_kwh_share_in_tariff_pct` (double), `data_source` (string), `gold_processed_at` (timestamp).

## 4. Réconciliation et tolérances
- Référentiel de réconciliation : fenêtre `2014-02-26 00:00:00` → `2014-02-28 00:00:00` (UTC), comparée entre `silver/readings` filtrée et `gold/stream` (`483 614` mesures, `4 994` foyers).
- Tolérances retenues : comparaison exacte (`0` écart) sur entiers/booléens/dates/timestamps, et `abs_tol = 1e-6` kWh / `rel_tol = 1e-9` sur flottants IEEE-754 `double` (écart maximal observé : `9,60e-10` kWh).
- Rapports détaillés : `reports/quality/batch_stream_reconciliation.json` et `reports/quality/batch_stream_reconciliation.md`.
