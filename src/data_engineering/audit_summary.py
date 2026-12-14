"""Analyse du tableau d'audit (une ligne par foyer). Pandas seul, pas de Spark."""
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV = PROJECT_ROOT / "data" / "interim" / "household_audit_168files.csv"

df = pd.read_csv(CSV, parse_dates=["ts_min", "ts_max"])
df["id_num"] = df["lcl_id"].str[3:].astype(int)
df["jours"] = df["nb_attendu"] / 48
df["miss_pct"] = 100 * df["manquants"] / df["nb_attendu"]
pd.set_option("display.width", 200)

print("=== 1. Identifiants ===")
print("Foyers :", len(df), "| id min / max :", df["id_num"].min(), "/", df["id_num"].max())
print("Numéros absents entre min et max :",
      df["id_num"].max() - df["id_num"].min() + 1 - len(df))

print("\n=== 2. Durée de l'historique (en jours) par tarif ===")
print(df.groupby("tariff_min")["jours"].describe().round(0).to_string())

print("\n=== 3. Foyers qui entrent dans l'essai, par mois de début ===")
print(pd.crosstab(df["ts_min"].dt.to_period("M"), df["tariff_min"]).to_string())

print("\n=== 4. Foyers actifs chaque mois ===")
rows = []
for m in pd.period_range(df["ts_min"].min(), df["ts_max"].max(), freq="M"):
    act = (df["ts_min"] <= m.end_time) & (df["ts_max"] >= m.start_time)
    rows.append({
        "mois": str(m),
        "actifs": int(act.sum()),
        "Std": int((act & (df["tariff_min"] == "Std")).sum()),
        "ToU": int((act & (df["tariff_min"] == "ToU")).sum()),
    })
print(pd.DataFrame(rows).to_string(index=False))

print("\n=== 5. Foyers présents toute l'année 2013 ===")
full13 = (df["ts_min"] <= "2013-01-01") & (df["ts_max"] >= "2013-12-31")
print("Présents toute 2013          :", df[full13].groupby("tariff_min").size().to_dict())
print("  dont moins de 1 % de trous :",
      df[full13 & (df["miss_pct"] < 1)].groupby("tariff_min").size().to_dict())

print("\n=== 6. Foyers qui s'arrêtent avant la fin (2014-02-28) ===")
early = df["ts_max"] < "2014-02-28"
print(int(early.sum()), df[early].groupby("tariff_min").size().to_dict())

print("\n=== 7. Part de trous par foyer (en %) ===")
print(df["miss_pct"].quantile([0.5, 0.9, 0.95, 0.99]).round(3).to_string())
print("Maximum :", round(df["miss_pct"].max(), 2))
for t in (1, 5, 10, 20):
    print(f"Foyers avec plus de {t:>2} % de trous :", int((df["miss_pct"] > t).sum()))

print("\n=== 8. kWh maximum par foyer ===")
print(df["kwh_max"].quantile([0.5, 0.99]).round(2).to_string())
print("Foyers avec un pic au-dessus de 5 kWh :", int((df["kwh_max"] > 5).sum()))
