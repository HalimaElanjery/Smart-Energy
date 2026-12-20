# Suivi d'expériences et gestion des modèles avec MLflow — Smart Energy

## 1. Architecture MLflow retenue

L'intégration MLflow suit une architecture locale adaptée à Windows 11 et à la contrainte mémoire (`15,8 Go` de RAM), sans serveur cloud ni conteneur supplémentaire :

- **Backend Store (métadonnées, paramètres, métriques, tags, Model Registry)** : base SQLite locale `sqlite:///D:/smart-energy/mlflow.db`.
- **Artifact Store (rapports JSON/MD et `PipelineModel` Spark MLlib)** : stockage local `file:///D:/smart-energy/mlruns`.
- **Staging DFS temporaire pour `mlflow.spark`** : `D:\spark-temp\mlflow_dfs_tmp` (enregistrement) et `D:\spark-temp\mlflow_verify_dfs` (rechargement), nettoyés après exécution.
- **Exclusion Git** : `mlruns/` et `mlflow.db` sont ignorés dans [.gitignore](../.gitignore) pour ne pas alourdir le dépôt.

---

## 2. Installation et dépendances

- **Sauvegarde préalable** : requirements.pre_mlflow.txt (copie locale non versionnée `../configs/requirements.pre_mlflow.txt`).
- **Version installée** : `mlflow==3.18.2`, ajoutée dans [requirements.txt](../requirements.txt).
- **Socle Big Data préservé (inchangé)** : Python `3.11.9`, OpenJDK `17.0.21`, `pyspark==4.2.0`, `delta-spark==4.4.1`, `pandas==2.3.3`, `numpy==2.4.6`, `pyarrow==26.0.1`, `great-expectations==1.25.0`.
- **Vérification de cohérence** : `pip check` → `No broken requirements found.`
- **Note Windows / Spark** : l'optimisation des JARs locaux dans [spark_utils.py](../src/data_engineering/spark_utils.py) est conservée telle quelle (`spark.driver.extraClassPath`, exclusion des JARs Hadoop conflictuels).

Commandes d'activation et d'installation utilisées dans `.venv-delta` :

```powershell
Set-Location D:\smart-energy
.\scripts\activate.ps1
pip install --no-cache-dir mlflow==3.18.2
pip check
```

---

## 3. Configuration et organisation des expériences

Deux expériences distinctes séparent les versions de Feature Engineering (sans aucun réentraînement, ni altération de `models/spark_mllib/` et `models/spark_mllib_v2/`) :

1. **`SmartEnergy_ML_v1`** (id `1`) :
   - Enregistre les paramètres, métriques (`Train`, `Validation`, `Test`), durées d'entraînement et rapports JSON/MD des 3 runs historiques `v1` (`linear_regression_v1`, `random_forest_v1`, `gbt_v1`).
   - Les `PipelineModel` Spark `v1` restent archivés localement dans `models/spark_mllib/` (`model_logged = false`).
2. **`SmartEnergy_ML_v2`** (id `2`) :
   - Enregistre les paramètres, métriques (`Train`, `Validation`, `Test`), durées d'entraînement, rapports JSON/MD **et** les 3 `PipelineModel` Spark MLlib `v2` (`linear_regression_v2`, `random_forest_v2`, `gbt_v2`).
   - Enregistre le meilleur modèle retenu sur Validation RMSE dans le **Model Registry** sous le nom `SmartEnergy_GBT_v2` (version `1`).

### Tags communs à tous les runs
- `project = smart-energy`
- `framework = pyspark-ml`
- `feature_version = v1` ou `v2`
- `dataset = low-carbon-london`
- `model_type = regression`
- `is_best_on_validation = true` ou `false`
- `data_version` et `trained_at_utc` (issus de `mlflow_run_spec.json`)

---

## 4. Paramètres, métriques et artefacts enregistrés

Pour chaque run, [log_mlflow.py](../src/machine_learning/log_mlflow.py) enregistre :

- **Paramètres** : `model_name`, `feature_version`, `data_version`, `n_households` (`250`), `train_rows`, `validation_rows`, `test_rows`, `train_period`, `validation_period`, `test_period`, et chaque hyperparamètre préfixé `hp_*` depuis `mlflow_run_spec.json`.
- **Métriques** : `train_duration_sec`, et pour chaque split (`train`, `validation`, `test`) : `*_rmse`, `*_mae`, `*_r2`, `*_wape`.
- **Artefacts (`reports/`)** :
  - `model_comparison.json` et `model_comparison.md` ([rapports v1](../reports/ml/model_comparison.md), [rapports v2](../reports/ml_v2/model_comparison.md))
  - `feature_engineering_summary.json` ([v1](../reports/ml/feature_engineering_summary.json), [v2](../reports/ml_v2/feature_engineering_summary.json))
  - `mlflow_run_spec.json` ([v1](../models/spark_mllib/mlflow_run_spec.json), [v2](../models/spark_mllib_v2/mlflow_run_spec.json))
- **Modèles Spark (`model/`, v2 uniquement)** : sérialisés via `mlflow.spark.log_model(..., artifact_path="model", pip_requirements=["pyspark==4.2.0"])` avec `dfs_tmpdir` explicite sous `D:\spark-temp\mlflow_dfs_tmp`.

---

## 5. Résultats enregistrés (`v1` et `v2`)

Extrait vérifié de mlflow_verification.json (copie locale non versionnée `../reports/ml_v2/mlflow_verification.json`) :

| Expérience | Run | `run_id` | Val RMSE | Test RMSE | Test MAE | Test R² | Test WAPE | Spark Model MLflow |
|---|---|---|---:|---:|---:|---:|---:|---|
| `SmartEnergy_ML_v1` | `linear_regression_v1` | `2f2b6db9ec1d46c7955fbd6e584bd5bc` | `0.1563` | `0.1735` | `0.0848` | `0.6636` | `37.25 %` | Non (archivé local) |
| `SmartEnergy_ML_v1` | `random_forest_v1` | `41e4bff9a4a747eeb6047fde5df4b9ee` | `0.1543` | `0.1716` | `0.0810` | `0.6708` | `35.59 %` | Non (archivé local) |
| `SmartEnergy_ML_v1` | `gbt_v1` | `22994f7a43cf41619f1dc567368d0b31` | `0.1537` | `0.1700` | `0.0812` | `0.6770` | `35.64 %` | Non (archivé local) |
| `SmartEnergy_ML_v2` | `linear_regression_v2` | `4307b5c6d7f34146a510a47fd85b8625` | `0.1562` | `0.1732` | `0.0847` | `0.6647` | `37.19 %` | Oui (`runs:/.../model`) |
| `SmartEnergy_ML_v2` | `random_forest_v2` | `3b62892c8f9c4474b831b01cfe2c4955` | `0.1538` | `0.1708` | `0.0807` | `0.6737` | `35.44 %` | Oui (`runs:/.../model`) |
| `SmartEnergy_ML_v2` | **`gbt_v2`** | `253ce5f3940b4306ba62265a741bfde1` | **`0.1533`** | **`0.1695`** | `0.0810` | **`0.6789`** | `35.59 %` | **Oui + Registry `SmartEnergy_GBT_v2/1`** |

---

## 6. Enregistrement, rechargement et vérification des prédictions

Le script [verify_mlflow.py](../src/machine_learning/verify_mlflow.py) contrôle automatiquement :

1. La présence des `2` expériences (`3` runs chacune) et des `5` tags obligatoires.
2. La présence de `SmartEnergy_GBT_v2` version `1` dans le Model Registry.
3. Le rechargement des 3 pipelines `v2` (`runs:/...`) et du modèle enregistré (`models:/SmartEnergy_GBT_v2/1`) via `mlflow.spark.load_model()`.
4. La stricte égalité des prédictions sur `1 000` lignes de `data/interim/ml_features_v2/test` par rapport aux modèles originaux de `models/spark_mllib_v2/` :

| Modèle vérifié | URI MLflow | Lignes testées | `max_abs_pred_diff` | Résultat |
|---|---|---:|---:|---|
| `linear_regression` | `runs:/4307b5c6d7f34146a510a47fd85b8625/model` | `1 000` | `0.0` | `exact_match = true` |
| `random_forest` | `runs:/3b62892c8f9c4474b831b01cfe2c4955/model` | `1 000` | `0.0` | `exact_match = true` |
| `gbt` | `runs:/253ce5f3940b4306ba62265a741bfde1/model` | `1 000` | `0.0` | `exact_match = true` |
| `SmartEnergy_GBT_v2` (Registry) | `models:/SmartEnergy_GBT_v2/1` | `1 000` | `0.0` | `exact_match = true` |

Rapports générés :
- mlflow_tracking_summary.json (copie locale non versionnée `../reports/ml_v2/mlflow_tracking_summary.json`) (durée d'enregistrement : `124.3 s`).
- mlflow_verification.json (copie locale non versionnée `../reports/ml_v2/mlflow_verification.json`) (durée de vérification : `103.1 s`, `all_ok = true`).

---

## 7. Commandes PowerShell

### Enregistrer les expériences (idempotent sur les runs existants)
```powershell
Set-Location D:\smart-energy
.\scripts\activate.ps1
(Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory).AvailableMBytes
python -u src\machine_learning\log_mlflow.py *> logs\mlflow_log.log
```

### Vérifier les expériences, le Registry et le rechargement des modèles
```powershell
Set-Location D:\smart-energy
.\scripts\activate.ps1
(Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory).AvailableMBytes
python -u src\machine_learning\verify_mlflow.py *> logs\mlflow_verify.log
```

### Démarrer l'interface Web MLflow locale
```powershell
Set-Location D:\smart-energy
.\scripts\activate.ps1
mlflow ui --backend-store-uri sqlite:///D:/smart-energy/mlflow.db --default-artifact-root file:///D:/smart-energy/mlruns --host 127.0.0.1 --port 5000
```

Ouvrir ensuite `http://127.0.0.1:5000` dans un navigateur. Lors du test de validation local, le serveur a répondu `HTTP 200` et exposé les expériences `SmartEnergy_ML_v1` (id `1`), `SmartEnergy_ML_v2` (id `2`) et `Default` (id `0`) via `/api/2.0/mlflow/experiments/search`.

---

## 8. Remarques et limites

- `mlflow.spark.log_model` utilise ici `artifact_path="model"` (paramètre actif en `mlflow 3.18.2`) avec `pip_requirements=["pyspark==4.2.0"]` afin d'éviter les avertissements d'inférence d'environnement sous Windows.
- Les modèles `v2` restent entraînés sur l'échantillon stratifié de `250` foyers documenté dans [machine_learning.md](machine_learning.md).
- Aucune donnée Bronze, Silver, Gold, ni aucun checkpoint ou offset Kafka n'est modifié par le suivi MLflow.
