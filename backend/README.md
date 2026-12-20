# API Dashboard Smart Energy

L’API lit les snapshots Delta Gold avec Delta-rs et DataFusion. Stream représente
un rejeu historique. Aucune session Spark n’est démarrée.

## Lancement sous Windows

Depuis la racine du projet, avec l’environnement Dashboard existant

```powershell
.\.venv-dashboard\Scripts\python.exe -B -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

Ouvrir [la documentation interactive](http://127.0.0.1:8000/docs).
La variable `SMART_ENERGY_GOLD_ROOT` permet de changer la racine Gold.

## Routes

| Route | Filtres facultatifs |
| --- | --- |
| `/health` | None |
| `/api/dashboard/summary` | `source`, `start_date`, `end_date` |
| `/api/dashboard/daily` | `source`, `start_date`, `end_date` |
| `/api/dashboard/monthly` | `source`, `start_month`, `end_month` |
| `/api/dashboard/tariffs` | `source`, `tariff` |
| `/api/dashboard/peaks` | `source`, `tariff`, `hour`, `day_of_week`, `is_weekend`, `is_peak_window` |
| `/api/dashboard/households` | `source`, `tariff`, `lcl_id` |

Toutes les routes utilisent GET. La source vaut `batch` par défaut et accepte
`batch` ou `stream`. Les bornes de dates ISO sont inclusives, les mois suivent
YYYY-MM. Les jours londoniens vont de lundi (1) à dimanche (7). Les cinq routes
de tables acceptent `limit` (1 à 1000, défaut 100) et `offset` (défaut 0).
Leurs réponses incluent la version Delta, le total filtré et les éléments.
Summary agrège la table quotidienne sans additionner les foyers entre jours.
Les autres tables agrégées ne permettent pas de filtrage temporel arbitraire.

Les paramètres invalides renvoient 422. Un snapshot indisponible renvoie 503.
Chaque requête ouvre un snapshot. Le comptage et la pagination utilisent ce
snapshot. Le moteur peut parcourir ou trier les données correspondantes.
Seule la page demandée est convertie en lignes Python.

## Tests

Depuis la racine du projet

```powershell
.\.venv-dashboard\Scripts\python.exe -B -m pytest backend/tests -q
```

Les tests utilisent les tables Gold réelles et comparent les empreintes, tailles
et dates de modification avant et après la suite. Ils attendent la version
Delta 1. Si Gold est remplacé, réviser les références de comptage et de schéma.
