# Modélisation prédictive Spark MLlib — Smart Energy (v2)

## 1. Objectif de prédiction à 30 minutes
- **Problématique** : prédire la consommation électrique `kwh` d'un foyer à l'horizon exact **$t + 30\text{ minutes}$** à partir de son historique strictement antérieur et des caractéristiques calendaires en heure locale de Londres.
- **Usage décisionnel** : anticiper la charge résidentielle à court terme et disposer d'une valeur attendue pour repérer les consommations inhabituelles (écarts réel / prédit).

## 2. Échantillonnage contrôlé (contrainte 16 Go de RAM)
Pour limiter le coût de calcul sur la machine locale, [feature_engineering.py](../src/machine_learning/feature_engineering.py) sélectionne un échantillon déterministe et stratifié de 250 foyers. La sélection exige une mesure au plus tard le 15 octobre 2012 et une mesure au plus tôt le 1er février 2014. Ces critères ne garantissent pas une observation continue sur toute la période. Le [rapport historique des variables](../reports/ml_v2/feature_engineering_summary.json) indique 199 foyers Std et 51 foyers ToU.

## 3. Variables historiques à décalage temporel exact et variables temporelles
Contrairement à la version initiale `v1` (qui utilisait des positions de lignes `F.lag(kwh, k)` sensibles aux trous), la version `v2` calcule toutes les variables historiques par **intervalles temporels exacts** via `Window.partitionBy("lcl_id").orderBy(F.unix_timestamp("ts"))` (`rangeBetween` en secondes) :

### Variables historiques (strictement causales)
- `lag_1` : consommation exactement à `ts - 30 min` (`rangeBetween(-1800, -1800)`).
- `lag_2` : consommation exactement à `ts - 1 h` (`rangeBetween(-3600, -3600)`).
- `lag_48` : consommation exactement à `ts - 24 h` (`rangeBetween(-86400, -86400)`).
- `lag_336` : consommation exactement à `ts - 7 j` (`rangeBetween(-604800, -604800)`).
- `rolling_mean_4` : moyenne des mesures comprises dans `[ts - 2 h, ts - 30 min]` (`rangeBetween(-7200, -1800)` — exclut `ts` courant et toute observation future).
- `rolling_mean_48` : moyenne des mesures comprises dans `[ts - 24 h, ts - 30 min]` (`rangeBetween(-86400, -1800)` — exclut `ts` courant et toute observation future).
- `household_past_mean_kwh` : moyenne cumulée du foyer strictement avant `ts` (`rangeBetween(unboundedPreceding, -1)`).

### Variables temporelles (`Europe/London`) et tarifaires
- Conversion explicite via `from_utc_timestamp(ts, 'Europe/London')` : `hour_london` (`0..23`), `slot_london` (`0..47`), `day_of_week_london` (`1..7`), `month_num` (`1..12`), `is_weekend` (`0/1`), `period_of_day` (`night`, `morning`, `afternoon`, `evening`).
- `tariff` (`Std` / `ToU`), indexé (`StringIndexer`) et encodé (`OneHotEncoder`).

## 4. Traitement des timestamps absents et des 873 observations exclues
- **Garantie d'horizon $t + 30\text{ min}$** : lorsqu'un créneau `ts - 30 min` (`lag_1`) est absent dans Silver (aucune imputation amont), l'intervalle entre la dernière mesure disponible et la cible dépasse 30 minutes. Ces **`873` observations** sur `6 161 491` (`0,0142 %`) sont explicitement identifiées et exclues (`570` en Train, `125` en Validation, `178` en Test), garantissant que les **`6 160 618` lignes conservées** prédisent exactement à `+30 minutes`.
- **Timestamps absents sur les autres retards** : les créneaux manquants à `ts - 1 h`, `ts - 24 h` ou `ts - 7 j` produisent `NULL` sur `lag_2` (`865` au total), `lag_48` (`8 905`) et `lag_336` (`17 429`), puis sont complétés dans le `Pipeline` MLlib par un `Imputer(strategy="median")` ajusté **exclusivement sur `Train`**. (`rolling_mean_4`, `rolling_mean_48` et `household_past_mean_kwh` ont `0` `NULL` sur les lignes conservées).

## 5. Séparation chronologique Train / Validation / Test
| Split | Période exacte (UTC) | Lignes brutes | Exclues (`ts-30m` absent) | Conservées (`v2`) | Moyenne `kwh` | Écart-type | `lag_2` NULL | `lag_48` NULL | `lag_336` NULL |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Train** | `2012-10-01 00:00:00` → `2013-09-30 23:30:00` | `4 367 926` | `570` | **`4 367 356`** | `0,2047` | `0,2687` | `564` | `5 369` | `13 528` |
| **Validation** | `2013-10-01 00:00:00` → `2013-11-30 23:30:00` | `730 405` | `125` | **`730 280`** | `0,2013` | `0,2556` | `124` | `1 224` | `1 485` |
| **Test** | `2013-12-01 00:00:00` → `2014-02-28 00:00:00` | `1 063 160` | `178` | **`1 062 982`** | `0,2277` | `0,2991` | `177` | `2 312` | `2 416` |
| **Total** | `2012-10-01` → `2014-02-28` | `6 161 491` | **`873`** | **`6 160 618`** | — | — | `865` | `8 905` | `17 429` |

*(Chaque split comprend exactement les `250` foyers : `199 Std` et `51 ToU` ; les données de `2012-09` sont lues en amont uniquement pour amorcer les retards de début octobre 2012.)*

## 6. Modèles Spark MLlib entraînés et métriques `v2`
Trois `Pipeline` Spark MLlib ([train_model.py](../src/machine_learning/train_model.py)) ont été ajustés sur `Train` uniquement (`StringIndexer` → `OneHotEncoder` → `Imputer` → `VectorAssembler` → [+ `StandardScaler` pour la régression linéaire] → estimateur) et comparés à deux références naïves ([evaluate_model.py](../src/machine_learning/evaluate_model.py)) :

1. **`LinearRegression`** (`maxIter=50`, `regParam=0.01`, `elasticNetParam=0.0`, `StandardScaler(withMean=True, withStd=True)`).
2. **`RandomForestRegressor`** (`numTrees=30`, `maxDepth=8`, `maxBins=64`, `minInstancesPerNode=20`, `subsamplingRate=0.5`, `seed=42`).
3. **`GBTRegressor`** (`maxIter=25`, `maxDepth=6`, `maxBins=64`, `stepSize=0.1`, `subsamplingRate=0.5`, `seed=42`).

### Tableau des performances `v2` (Train, Validation, Test)
| Modèle | Split | Lignes | RMSE | MAE | R² | WAPE |
|---|---|---:|---:|---:|---:|---:|
| `baseline_lag1` (`ts - 30 min`) | Train | `4 367 356` | `0,1828` | `0,0798` | `0,5370` | `38,96 %` |
| `baseline_lag1` | Validation | `730 280` | `0,1789` | `0,0789` | `0,5104` | `39,17 %` |
| `baseline_lag1` | **Test** | `1 062 982` | `0,1973` | `0,0856` | `0,5649` | `37,58 %` |
| `baseline_lag48` (`ts - 24 h`) | Train | `4 361 987` | `0,2449` | `0,1151` | `0,1693` | `56,22 %` |
| `baseline_lag48` | Validation | `729 056` | `0,2428` | `0,1158` | `0,0986` | `57,49 %` |
| `baseline_lag48` | **Test** | `1 060 670` | `0,2716` | `0,1283` | `0,1755` | `56,33 %` |
| `linear_regression` | Train | `4 367 356` | `0,1593` | `0,0778` | `0,6487` | `38,00 %` |
| `linear_regression` | Validation | `730 280` | `0,1562` | `0,0768` | `0,6266` | `38,14 %` |
| `linear_regression` | **Test** | `1 062 982` | `0,1732` | `0,0847` | `0,6647` | `37,19 %` |
| `random_forest` | Train | `4 367 356` | `0,1566` | `0,0743` | `0,6602` | `36,31 %` |
| `random_forest` | Validation | `730 280` | `0,1538` | **`0,0735`** | `0,6381` | **`36,52 %`** |
| `random_forest` | **Test** | `1 062 982` | `0,1708` | **`0,0807`** | `0,6737` | **`35,44 %`** |
| **`gbt`** *(retenu sur Validation RMSE)* | Train | `4 367 356` | `0,1556` | `0,0747` | `0,6645` | `36,48 %` |
| **`gbt`** | Validation | `730 280` | **`0,1533`** | `0,0741` | **`0,6405`** | `36,79 %` |
| **`gbt`** | **Test** | `1 062 982` | **`0,1695`** | `0,0810` | **`0,6789`** | `35,59 %` |

- **Meilleur modèle (sélectionné sur Validation RMSE)** : **`gbt`**, réduisant la RMSE Test de **`14,1 %`** face à `baseline_lag1` (`0,1695` vs `0,1973`) et de **`37,6 %`** face à `baseline_lag48` (`0,2716`), avec `R² = 0,6789` (à noter que `random_forest` obtient une MAE Test quasi identique légèrement inférieure : `0,0807` vs `0,0810`).
- **Variables les plus importantes (`gbt`)** : `lag_1_imp` (`68,54 %`), `slot_london` (`5,72 %`), `lag_336_imp` (`5,40 %`), `rolling_mean_48_imp` (`5,37 %`), `lag_48_imp` (`5,18 %`), `lag_2_imp` (`2,32 %`), `household_past_mean_kwh_imp` (`2,14 %`), `rolling_mean_4_imp` (`2,05 %`), `hour_london` (`1,54 %`).
- **Erreurs sur Test (`gbt`)** : par tarif, `ToU` (`RMSE 0,1556`, `MAE 0,0749`, `WAPE 34,30 %`) vs `Std` (`RMSE 0,1729`, `MAE 0,0826`, `WAPE 35,90 %`) ; par mois, `2013-12` (`RMSE 0,1685`), `2014-01` (`0,1698`), `2014-02` (`0,1702`).

## 7. Comparaison des résultats `v1` vs `v2` (sur Test)
Sur les résultats historiques de test, la version `v2` présente une RMSE inférieure pour les trois estimateurs entraînés. Les références naïves présentent des résultats proches, parfois identiques après arrondi. Les différences de périmètre et d’effectifs entre versions doivent être prises en compte lors de l’interprétation :

| Modèle | RMSE `v1` | RMSE `v2` | Δ RMSE | MAE `v1` | MAE `v2` | R² `v1` | R² `v2` |
|---|---:|---:|---:|---:|---:|---:|---:|
| `baseline_lag1` | `0,1973` | `0,1973` | `-0,0000` | `0,0856` | `0,0856` | `0,5648` | `0,5649` |
| `baseline_lag48` | `0,2718` | `0,2716` | `-0,0003` | `0,1284` | `0,1283` | `0,1741` | `0,1755` |
| `linear_regression` | `0,1735` | `0,1732` | `-0,0003` | `0,0848` | `0,0847` | `0,6636` | `0,6647` |
| `random_forest` | `0,1716` | `0,1708` | `-0,0008` | `0,0810` | `0,0807` | `0,6708` | `0,6737` |
| `gbt` | `0,1700` | **`0,1695`** | `-0,0005` | `0,0812` | `0,0810` | `0,6770` | **`0,6789`** |

## 8. Contrôles de causalité, d'alignement et d'absence de fuite
- **Alignement temporel exact vérifié** : contrôle indépendant par jointures sur `silver/readings` sur l'ensemble des **`6 160 618` lignes** de `v2` → **`0` écart** pour `lag_1` (`ts - 30 min`), `lag_2` (`ts - 1 h`), `lag_48` (`ts - 24 h`) et `lag_336` (`ts - 7 j`) (`temporal_alignment_ok = True`).
- **Causalité de `household_past_mean_kwh`** : le calcul utilise les mesures du foyer strictement antérieures au timestamp de la cible. Le document de travail rapporte un contrôle ponctuel sur un foyer. Son identifiant n’est pas reproduit ici afin de limiter la diffusion de données individuelles.
- **Découpage chronologique strict** : `Train` (`<= 2013-09-30 23:30`) < `Validation` (`2013-10-01 00:00` → `2013-11-30 23:30`) < `Test` (`>= 2013-12-01 00:00`).
- **Transformateurs ajustés sur `Train` seul** : `ImputerModel.surrogateDF` (`lag_1 = 0.117`) et `StandardScalerModel.mean[0]` (`0.204739`) correspondent exactement aux statistiques de `Train` seul ; les 3 pipelines `v2` se rechargent tous via `PipelineModel.load()`.

## 9. Emplacements des artefacts (`v2` et archives `v1`)
- **Features `v2`** (`data/interim/ml_features_v2/{train,validation,test}`) — `v1` conservée dans `data/interim/ml_features/`.
- **Modèles sauvegardés `v2`** : `models/spark_mllib_v2/linear_regression/`, `models/spark_mllib_v2/random_forest/`, `models/spark_mllib_v2/gbt/` et spécification MLflow [mlflow_run_spec.json](../models/spark_mllib_v2/mlflow_run_spec.json) (`v1` conservée dans `models/spark_mllib/`).
- **Rapports `v2`** : [feature_engineering_summary.json](../reports/ml_v2/feature_engineering_summary.json), [model_comparison.json](../reports/ml_v2/model_comparison.json) et [model_comparison.md](../reports/ml_v2/model_comparison.md) (`v1` conservée dans [reports/ml/model_comparison.md](../reports/ml/model_comparison.md)).
- **Scripts** : [feature_engineering.py](../src/machine_learning/feature_engineering.py), [train_model.py](../src/machine_learning/train_model.py), [evaluate_model.py](../src/machine_learning/evaluate_model.py).

## 10. Limites connues du modèle
1. **Échantillon de `250` foyers sur `5 561`** : sélection stratifiée déterministe (`Std`/`ToU`) rendue nécessaire par la contrainte de `15,8 Go` de RAM ; ne couvre pas toute la diversité des `5 561` foyers.
2. **Données historiques et saisonnalité hivernale** : relevés historiques `2011–2014`, avec un seul hiver complet (`2012–2013`) dans `Train` pour prédire l'hiver `2013–2014` (moyenne plus élevée en Test : `0,2277` vs `0,2047` kWh en Train).
3. **Absence de variables externes** : pas de données météorologiques (température, nébulosité), de calendrier des jours fériés britanniques ni de signaux tarifaires `ToU` (prix dynamiques appliqués en 2013).
4. **Exclusion des créneaux précédés d'un trou** : les `873` observations sans relevé à `ts - 30 min` sont exclues pour garantir l'horizon exact ; en inférence réelle, un repli ou une alerte sur donnée manquante serait requis.
5. **Prototype universitaire hors production** : le suivi des expériences est documenté avec MLflow et trois DAGs Airflow sont présents dans le projet. Ces composants ne garantissent pas une disponibilité ou une sécurité en production. Les validations d’exécution citées restent historiques.
