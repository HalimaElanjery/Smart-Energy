# Smart Energy

Plateforme intelligente de prédiction et d'optimisation de la consommation électrique
(PFE Intelligence Artificielle et Big Data).

**Dataset :** Smart meters in London (UK Power Networks), mesures toutes les 30 minutes.

## Stack
PySpark, Parquet, Scikit-learn, XGBoost, PyTorch (LSTM), FastAPI, React, PostgreSQL.

## Installation (Windows / PowerShell)
```powershell
py -3.11 -m venv .venv
.\scripts\activate.ps1
pip install -r requirements.txt
python scripts\test_spark.py
```

Prérequis : Python 3.11, JDK 17.

## Avancement
- [x] Phase 0 : cadrage et architecture
- [x] Phase 1 : environnement et dépôt
- [ ] Phase 2 : dataset
