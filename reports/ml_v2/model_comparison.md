# Comparaison des modèles Spark MLlib — v2 (alignement temporel exact)

- **Échantillon** : `250` foyers (`Std`/`ToU`), horizon exact **$t+30\text{ min}$** (`lag_1` = `ts - 30m`, `lag_48` = `ts - 24h`, `lag_336` = `ts - 7j`).
- **Audit d'alignement temporel** : `6,160,618` lignes vérifiées — écarts `lag_1`=`0`, `lag_48`=`0`, `lag_336`=`0` (**OK=True**).
- **Rechargement des 3 pipelines** : `{'linear_regression': True, 'random_forest': True, 'gbt': True}`.
- **Meilleur modèle sur Validation (RMSE)** : **`gbt`**

## 1. Lignes conservées, exclues et timestamps manquants

| Split | Lignes brutes | Exclues (`ts-30m` absent) | Conservées | `lag_2` NULL | `lag_48` NULL | `lag_336` NULL |
|---|---:|---:|---:|---:|---:|---:|
| train | 4,367,926 | 570 | 4,367,356 | 564 | 5,369 | 13,528 |
| validation | 730,405 | 125 | 730,280 | 124 | 1,224 | 1,485 |
| test | 1,063,160 | 178 | 1,062,982 | 177 | 2,312 | 2,416 |

## 2. Performances v2 (Validation et Test)

| Modèle | Split | Lignes | RMSE | MAE | R² | WAPE |
|---|---|---:|---:|---:|---:|---:|
| `baseline_lag1` | train | 4,367,356 | 0.1828 | 0.0798 | 0.5370 | 38.96% |
| `baseline_lag1` | validation | 730,280 | 0.1789 | 0.0789 | 0.5104 | 39.17% |
| `baseline_lag1` | test | 1,062,982 | 0.1973 | 0.0856 | 0.5649 | 37.58% |
| `baseline_lag48` | train | 4,361,987 | 0.2449 | 0.1151 | 0.1693 | 56.22% |
| `baseline_lag48` | validation | 729,056 | 0.2428 | 0.1158 | 0.0986 | 57.49% |
| `baseline_lag48` | test | 1,060,670 | 0.2716 | 0.1283 | 0.1755 | 56.33% |
| `linear_regression` | train | 4,367,356 | 0.1593 | 0.0778 | 0.6487 | 38.00% |
| `linear_regression` | validation | 730,280 | 0.1562 | 0.0768 | 0.6266 | 38.14% |
| `linear_regression` | test | 1,062,982 | 0.1732 | 0.0847 | 0.6647 | 37.19% |
| `random_forest` | train | 4,367,356 | 0.1566 | 0.0743 | 0.6602 | 36.31% |
| `random_forest` | validation | 730,280 | 0.1538 | 0.0735 | 0.6381 | 36.52% |
| `random_forest` | test | 1,062,982 | 0.1708 | 0.0807 | 0.6737 | 35.44% |
| `gbt` | train | 4,367,356 | 0.1556 | 0.0747 | 0.6645 | 36.48% |
| `gbt` | validation | 730,280 | 0.1533 | 0.0741 | 0.6405 | 36.79% |
| `gbt` | test | 1,062,982 | 0.1695 | 0.0810 | 0.6789 | 35.59% |

## 3. Comparaison v2 vs v1 sur Test

| Modèle | RMSE v1 | RMSE v2 | Δ RMSE | MAE v1 | MAE v2 | R² v1 | R² v2 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `baseline_lag1` | 0.1973 | 0.1973 | -0.0000 | 0.0856 | 0.0856 | 0.5648 | 0.5649 |
| `baseline_lag48` | 0.2718 | 0.2716 | -0.0003 | 0.1284 | 0.1283 | 0.1741 | 0.1755 |
| `linear_regression` | 0.1735 | 0.1732 | -0.0003 | 0.0848 | 0.0847 | 0.6636 | 0.6647 |
| `random_forest` | 0.1716 | 0.1708 | -0.0008 | 0.0810 | 0.0807 | 0.6708 | 0.6737 |
| `gbt` | 0.1700 | 0.1695 | -0.0005 | 0.0812 | 0.0810 | 0.6770 | 0.6789 |
