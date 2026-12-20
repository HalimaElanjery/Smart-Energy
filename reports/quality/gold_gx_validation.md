# Validation Great Expectations — Couche Gold

- **Version Great Expectations** : `1.25.0`
- **Verdict global (10 tables)** : **PASS**
- **Test négatif contrôlé (SIMULATION sur copie temporaire)** : **ECHEC_DETECTE_ATTENDU** (10 règles en échec sur 19)

## 1. Résultats par voie et par table

| Voie | Table | Règles | Réussies | Échouées | Statut |
|---|---|---:|---:|---:|:---:|
| batch | `daily_consumption` | 19 | 19 | 0 | **PASS** |
| batch | `monthly_consumption` | 20 | 20 | 0 | **PASS** |
| batch | `household_consumption` | 20 | 20 | 0 | **PASS** |
| batch | `tariff_analysis` | 19 | 19 | 0 | **PASS** |
| batch | `hourly_peak_indicators` | 24 | 24 | 0 | **PASS** |
| stream | `daily_consumption` | 19 | 19 | 0 | **PASS** |
| stream | `monthly_consumption` | 20 | 20 | 0 | **PASS** |
| stream | `household_consumption` | 20 | 20 | 0 | **PASS** |
| stream | `tariff_analysis` | 19 | 19 | 0 | **PASS** |
| stream | `hourly_peak_indicators` | 24 | 24 | 0 | **PASS** |

## 2. Test négatif contrôlé (copie temporaire `tariff_analysis`)

Anomalies injectées dans la copie temporaire (`data/interim/gold_tmp_gx_bad/tariff_analysis`) :
- 1 ligne corrompue (`tariff='BAD'`, `n_measures=-5`, `total_kwh=-10.0`, `avg_kwh_per_measure=99.0`)
- 1 doublon sur `tariff='Std'`

| Règle déclenchée | Colonne | Anormaux / Observé | Statut attendu |
|---|---|---:|:---:|
| `expect_table_row_count_to_be_between` | `None` | 4 | **ECHEC détecté** |
| `expect_column_pair_values_a_to_be_greater_than_b` | `['n_measures', 'n_households']` | 1 | **ECHEC détecté** |
| `expect_column_values_to_be_unique` | `tariff` | 2 | **ECHEC détecté** |
| `expect_column_values_to_be_in_set` | `tariff` | 1 | **ECHEC détecté** |
| `expect_column_values_to_be_between` | `n_measures` | 1 | **ECHEC détecté** |
| `expect_column_sum_to_be_between` | `n_measures` | 867810.0 | **ECHEC détecté** |
| `expect_column_values_to_be_between` | `total_kwh` | 1 | **ECHEC détecté** |
| `expect_column_sum_to_be_between` | `total_kwh` | 187119.57398729934 | **ECHEC détecté** |
| `expect_column_values_to_be_between` | `avg_formula_err` | 1 | **ECHEC détecté** |
| `expect_column_values_to_be_between` | `avg_kwh_per_household` | 1 | **ECHEC détecté** |
