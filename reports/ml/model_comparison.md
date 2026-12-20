# Comparaison des modèles Spark MLlib — Smart Energy

- **Échantillon** : `250` foyers (stratifié déterministe `Std`/`ToU`), horizon $t+30\text{ min}$ sans fuite temporelle.
- **Découpage chronologique** : Train `2012-10-01 00:00:00 -> 2013-09-30 23:30:00` | Validation `2013-10-01 00:00:00 -> 2013-11-30 23:30:00` | Test `2013-12-01 00:00:00 -> 2014-02-28 00:00:00`.
- **Meilleur modèle (sélectionné sur Validation RMSE)** : **`gbt`**

## 1. Tableau comparatif des performances (Validation et Test)

| Modèle | Split | Lignes | RMSE | MAE | R² | WAPE |
|---|---|---:|---:|---:|---:|---:|
| `baseline_lag1` | train | 4,367,902 | 0.1828 | 0.0798 | 0.5370 | 38.96% |
| `baseline_lag1` | validation | 730,405 | 0.1789 | 0.0789 | 0.5103 | 39.17% |
| `baseline_lag1` | test | 1,063,160 | 0.1973 | 0.0856 | 0.5648 | 37.59% |
| `baseline_lag48` | train | 4,366,774 | 0.2450 | 0.1152 | 0.1687 | 56.24% |
| `baseline_lag48` | validation | 730,405 | 0.2427 | 0.1158 | 0.0982 | 57.51% |
| `baseline_lag48` | test | 1,063,160 | 0.2718 | 0.1284 | 0.1741 | 56.39% |
| `linear_regression` | train | 4,367,926 | 0.1594 | 0.0779 | 0.6482 | 38.03% |
| `linear_regression` | validation | 730,405 | 0.1563 | 0.0768 | 0.6261 | 38.17% |
| `linear_regression` | test | 1,063,160 | 0.1735 | 0.0848 | 0.6636 | 37.25% |
| `random_forest` | train | 4,367,926 | 0.1572 | 0.0746 | 0.6576 | 36.45% |
| `random_forest` | validation | 730,405 | 0.1543 | 0.0738 | 0.6354 | 36.65% |
| `random_forest` | test | 1,063,160 | 0.1716 | 0.0810 | 0.6708 | 35.59% |
| `gbt` | train | 4,367,926 | 0.1562 | 0.0748 | 0.6621 | 36.54% |
| `gbt` | validation | 730,405 | 0.1537 | 0.0742 | 0.6387 | 36.85% |
| `gbt` | test | 1,063,160 | 0.1700 | 0.0812 | 0.6770 | 35.64% |

## 2. Analyse des erreurs sur Test (`gbt`)

### Par tarif (`Std` vs `ToU`)

| Tarif | Lignes | Moyenne réelle (kWh) | RMSE | MAE | WAPE |
|---|---:|---:|---:|---:|---:|
| `Std` | 845,611 | 0.2301 | 0.1734 | 0.0828 | 35.96% |
| `ToU` | 217,549 | 0.2185 | 0.1561 | 0.0750 | 34.34% |

### Par mois de Test

| Mois | Lignes | Moyenne réelle (kWh) | RMSE | MAE |
|---|---:|---:|---:|---:|
| `2013-12` | 371,870 | 0.2311 | 0.1689 | 0.0815 |
| `2014-01` | 369,927 | 0.2285 | 0.1705 | 0.0810 |
| `2014-02` | 321,363 | 0.2229 | 0.1707 | 0.0810 |

## 3. Importance des variables (`gbt`)

| Variable | Importance |
|---|---:|
| `lag_1_imp` | 0.6897 |
| `lag_48_imp` | 0.0605 |
| `rolling_mean_48_imp` | 0.0538 |
| `lag_336_imp` | 0.0478 |
| `slot_london` | 0.0393 |
| `hour_london` | 0.0285 |
| `household_past_mean_kwh_imp` | 0.0225 |
| `lag_2_imp` | 0.0222 |
| `rolling_mean_4_imp` | 0.0214 |
| `month_num` | 0.0064 |
| `tariff_ohe_Std` | 0.0030 |
| `period_ohe_morning` | 0.0022 |
