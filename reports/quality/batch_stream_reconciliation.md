# Rapport de réconciliation Batch / Streaming (couche Gold)

- **Verdict global** : **PASS**
- **Période exacte comparée (UTC)** : `2014-02-26 00:00:00` → `2014-02-28 00:00:00` (inclusive)
- **Nature des sources** : Voie Batch (`silver/readings` filtrée) vs Voie Streaming (`gold/stream`, issue du rejeu simulé `REPLAY_SIMULATION` via Kafka `se.readings`)
- **Tolérances numériques (flottants IEEE-754 double)** : `abs_tol = 1e-06`, `rel_tol = 1e-09` ; **comparaison exacte (`0` écart)** sur entiers, booléens, dates et chaînes.

## 1. Volumes de référence sur la fenêtre

- Mesures Batch filtrées : **483,614** (`4,994` foyers, `103663.757992` kWh)
- Mesures Silver Streaming : **483,614** (`4,994` foyers, `103663.757992` kWh)

## 2. Synthèse par table Gold

| Table Gold | Clé naturelle | Lignes (Batch / Stream) | Clés excl. | Mesures (Batch / Stream) | Écart total kWh | Statut |
|---|---|---:|---:|---:|---:|:---:|
| `daily_consumption` | `reading_date` | 3 / 3 | 0 / 0 | 483,614 / 483,614 | 8.149e-10 (rel 7.861e-15) | **PASS** |
| `monthly_consumption` | `month` | 1 / 1 | 0 / 0 | 483,614 / 483,614 | 9.604e-10 (rel 9.265e-15) | **PASS** |
| `household_consumption` | `lcl_id, tariff` | 4994 / 4994 | 0 / 0 | 483,614 / 483,614 | 1.455e-11 (rel 1.404e-16) | **PASS** |
| `tariff_analysis` | `tariff` | 2 / 2 | 0 / 0 | 483,614 / 483,614 | 1.164e-10 (rel 1.123e-15) | **PASS** |
| `hourly_peak_indicators` | `hour_london, day_of_week_london, tariff` | 98 / 98 | 0 / 0 | 483,614 / 483,614 | 1.455e-11 (rel 1.404e-16) | **PASS** |

## 3. Écarts maximaux colonne par colonne

### `daily_consumption` (PASS)

| Colonne | Type | Écart max absolu / lignes en écart | Écart max relatif | Statut |
|---|---|---:|---:|:---:|
| `n_households` | exact | 0 ligne(s) | 0 | OK |
| `n_measures` | exact | 0 ligne(s) | 0 | OK |
| `total_kwh` | float | 8.949e-10 (hors tol: 0) | 1.732e-14 | OK |
| `n_distinct_slots` | exact | 0 ligne(s) | 0 | OK |
| `avg_kwh_per_measure` | float | 3.719e-15 (hors tol: 0) | 1.723e-14 | OK |
| `avg_kwh_per_household` | float | 1.794e-13 (hors tol: 0) | 1.732e-14 | OK |
| `is_partial_period` | exact | 0 ligne(s) | 0 | OK |

### `monthly_consumption` (PASS)

| Colonne | Type | Écart max absolu / lignes en écart | Écart max relatif | Statut |
|---|---|---:|---:|:---:|
| `n_households` | exact | 0 ligne(s) | 0 | OK |
| `n_measures` | exact | 0 ligne(s) | 0 | OK |
| `total_kwh` | float | 9.604e-10 (hors tol: 0) | 9.265e-15 | OK |
| `n_days_present` | exact | 0 ligne(s) | 0 | OK |
| `n_distinct_slots` | exact | 0 ligne(s) | 0 | OK |
| `expected_days_in_month` | exact | 0 ligne(s) | 0 | OK |
| `expected_slots_in_month` | exact | 0 ligne(s) | 0 | OK |
| `is_partial_period` | exact | 0 ligne(s) | 0 | OK |
| `avg_kwh_per_measure` | float | 1.971e-15 (hors tol: 0) | 9.193e-15 | OK |
| `avg_kwh_per_household` | float | 1.918e-13 (hors tol: 0) | 9.242e-15 | OK |
| `prev_month_total_kwh` | float | 0.000e+00 (hors tol: 0) | 0.000e+00 | OK |
| `mom_pct_change` | float | 0.000e+00 (hors tol: 0) | 0.000e+00 | OK |

### `household_consumption` (PASS)

| Colonne | Type | Écart max absolu / lignes en écart | Écart max relatif | Statut |
|---|---|---:|---:|:---:|
| `n_measures` | exact | 0 ligne(s) | 0 | OK |
| `total_kwh` | float | 1.137e-13 (hors tol: 0) | 1.883e-15 | OK |
| `max_kwh` | float | 0.000e+00 (hors tol: 0) | 0.000e+00 | OK |
| `first_ts` | exact | 0 ligne(s) | 0 | OK |
| `last_ts` | exact | 0 ligne(s) | 0 | OK |
| `avg_kwh_per_measure` | float | 1.332e-15 (hors tol: 0) | 1.835e-15 | OK |
| `expected_slots` | exact | 0 ligne(s) | 0 | OK |
| `completeness_pct` | float | 0.000e+00 (hors tol: 0) | 0.000e+00 | OK |
| `is_partial_period` | exact | 0 ligne(s) | 0 | OK |

### `tariff_analysis` (PASS)

| Colonne | Type | Écart max absolu / lignes en écart | Écart max relatif | Statut |
|---|---|---:|---:|:---:|
| `n_households` | exact | 0 ligne(s) | 0 | OK |
| `n_measures` | exact | 0 ligne(s) | 0 | OK |
| `total_kwh` | float | 1.164e-10 (hors tol: 0) | 1.395e-15 | OK |
| `max_kwh` | float | 0.000e+00 (hors tol: 0) | 0.000e+00 | OK |
| `avg_kwh_per_measure` | float | 3.053e-16 (hors tol: 0) | 1.405e-15 | OK |
| `avg_kwh_per_household` | float | 2.842e-14 (hors tol: 0) | 1.350e-15 | OK |

### `hourly_peak_indicators` (PASS)

| Colonne | Type | Écart max absolu / lignes en écart | Écart max relatif | Statut |
|---|---|---:|---:|:---:|
| `n_households` | exact | 0 ligne(s) | 0 | OK |
| `n_measures` | exact | 0 ligne(s) | 0 | OK |
| `total_kwh` | float | 3.183e-12 (hors tol: 0) | 1.246e-15 | OK |
| `max_kwh` | float | 0.000e+00 (hors tol: 0) | 0.000e+00 | OK |
| `avg_kwh_per_measure` | float | 4.441e-16 (hors tol: 0) | 1.377e-15 | OK |
| `is_weekend` | exact | 0 ligne(s) | 0 | OK |
| `is_peak_window` | exact | 0 ligne(s) | 0 | OK |
| `share_of_tariff_kwh_pct` | float | 3.109e-15 (hors tol: 0) | 1.470e-15 | OK |
| `peak_kwh_share_in_tariff_pct` | float | 7.105e-15 (hors tol: 0) | 2.818e-16 | OK |

## 4. Comparaison ligne par ligne (tables agrégées)

### `daily_consumption`

| Clé | Indicateur | Batch | Streaming | Écart abs. | Écart rel. |
|---|---|---:|---:|---:|---:|
| `reading_date=2014-02-26` | `n_households` | 4993 | 4993 | 0 | 0 |
| `reading_date=2014-02-26` | `n_measures` | 239228 | 239228 | 0 | 0 |
| `reading_date=2014-02-26` | `total_kwh` | 50943.305995 | 50943.305995 | 7.276e-11 | 1.428e-15 |
| `reading_date=2014-02-26` | `avg_kwh_per_measure` | 0.212949 | 0.212949 | 3.053e-16 | 1.434e-15 |
| `reading_date=2014-02-26` | `is_partial_period` | False | False | 0 | 0 |
| `reading_date=2014-02-27` | `n_households` | 4990 | 4990 | 0 | 0 |
| `reading_date=2014-02-27` | `n_measures` | 239399 | 239399 | 0 | 0 |
| `reading_date=2014-02-27` | `total_kwh` | 51678.185998 | 51678.185998 | 8.949e-10 | 1.732e-14 |
| `reading_date=2014-02-27` | `avg_kwh_per_measure` | 0.215866 | 0.215866 | 3.719e-15 | 1.723e-14 |
| `reading_date=2014-02-27` | `is_partial_period` | False | False | 0 | 0 |
| `reading_date=2014-02-28` | `n_households` | 4987 | 4987 | 0 | 0 |
| `reading_date=2014-02-28` | `n_measures` | 4987 | 4987 | 0 | 0 |
| `reading_date=2014-02-28` | `total_kwh` | 1042.266000 | 1042.266000 | 1.364e-12 | 1.309e-15 |
| `reading_date=2014-02-28` | `avg_kwh_per_measure` | 0.208997 | 0.208997 | 2.776e-16 | 1.328e-15 |
| `reading_date=2014-02-28` | `is_partial_period` | True | True | 0 | 0 |

### `monthly_consumption`

| Clé | Indicateur | Batch | Streaming | Écart abs. | Écart rel. |
|---|---|---:|---:|---:|---:|
| `month=2014-02` | `n_households` | 4994 | 4994 | 0 | 0 |
| `month=2014-02` | `n_measures` | 483614 | 483614 | 0 | 0 |
| `month=2014-02` | `total_kwh` | 103663.757992 | 103663.757992 | 9.604e-10 | 9.265e-15 |
| `month=2014-02` | `avg_kwh_per_measure` | 0.214352 | 0.214352 | 1.971e-15 | 9.193e-15 |
| `month=2014-02` | `is_partial_period` | True | True | 0 | 0 |

### `tariff_analysis`

| Clé | Indicateur | Batch | Streaming | Écart abs. | Écart rel. |
|---|---|---:|---:|---:|---:|
| `tariff=Std` | `n_households` | 3966 | 3966 | 0 | 0 |
| `tariff=Std` | `n_measures` | 384201 | 384201 | 0 | 0 |
| `tariff=Std` | `total_kwh` | 83465.815995 | 83465.815995 | 1.164e-10 | 1.395e-15 |
| `tariff=Std` | `avg_kwh_per_measure` | 0.217245 | 0.217245 | 3.053e-16 | 1.405e-15 |
| `tariff=ToU` | `n_households` | 1028 | 1028 | 0 | 0 |
| `tariff=ToU` | `n_measures` | 99413 | 99413 | 0 | 0 |
| `tariff=ToU` | `total_kwh` | 20197.941997 | 20197.941997 | 3.638e-12 | 1.801e-16 |
| `tariff=ToU` | `avg_kwh_per_measure` | 0.203172 | 0.203172 | 2.776e-17 | 1.366e-16 |

## 5. Analyse et limites

- **Divergences métier** : aucune sur les 5 tables (0 clé manquante, 0 écart sur les entiers/booléens/dates).
- **Écarts flottants** : de l'ordre de $10^{-11}$ à $10^{-9}$ kWh, dus uniquement à l'ordre non associatif des additions IEEE-754 `double` distribuées dans Spark entre la lecture partitionnée Batch et les micro-lots Streaming.
- **Bornes et jours partiels** : le `2014-02-28` ne comporte que le créneau `00:00:00` (`4 987` foyers, `is_partial_period = True`), identique des deux côtés.
- **Limite de représentation** : le flux Streaming est un **rejeu simulé** (`REPLAY_SIMULATION`) du jeu historique et non un flux de compteurs en direct.
