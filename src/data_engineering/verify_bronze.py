"""Vérifie la couche Bronze : empreinte identique aux CSV (sans perte), métadonnées, historique."""
import argparse
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "lcl" / "partitioned"
RAW_SCHEMA = StructType([
    StructField("lcl_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("datetime_raw", StringType()),
    StructField("kwh_raw", StringType()),
])

parser = argparse.ArgumentParser()
parser.add_argument("--dir", default=r"data\lakehouse\bronze\readings")
parser.add_argument("--n-files", type=int, default=168)
args = parser.parse_args()

files = sorted(RAW_DIR.glob("*.csv"), key=lambda p: int(p.stem.split("_")[-1]))[: args.n_files]
uri = (PROJECT_ROOT / args.dir).as_uri()

spark = get_spark("verify-bronze", driver_memory="3g")
bronze = spark.read.format("delta").load(uri)
bronze.printSchema()


def fingerprint(df):
    """Nombre de lignes et somme des CRC32 du contenu brut : identique si aucune perte."""
    cols = ["lcl_id", "tariff_type", "datetime_raw", "kwh_raw"]
    return tuple(df.agg(F.count("*"), F.sum(F.crc32(F.concat_ws("|", *cols)))).collect()[0])


csv_df = spark.read.csv([f.as_uri() for f in files], header=True, schema=RAW_SCHEMA)
fb, fc = fingerprint(bronze), fingerprint(csv_df)
print("Empreinte Bronze :", fb)
print("Empreinte CSV    :", fc)
print("Contenu          :", "IDENTIQUE" if fb == fc else "DIFFERENT")

print("\nsource_file NULL    :", bronze.filter(F.col("source_file").isNull()).count())
print("ingested_at NULL    :", bronze.filter(F.col("ingested_at").isNull()).count())
print("batch_id NULL       :", bronze.filter(F.col("batch_id").isNull()).count())
print("Fichiers distincts  :", bronze.select("source_file").distinct().count(), "(attendu", len(files), ")")
per_file = bronze.groupBy("source_file").count().agg(F.min("count"), F.max("count")).collect()[0]
print("Lignes par fichier  : min", per_file[0], "/ max", per_file[1])
print("Texte 'Null' (kWh)  :", bronze.filter(F.trim("kwh_raw") == "Null").count())
print("Ingestion           :", *bronze.agg(F.min("ingested_at"), F.max("ingested_at")).collect()[0])
DeltaTable.forPath(spark, uri).history().select("version", "operation").show()
spark.stop()

