"""Test minimal : Spark peut-il écrire puis relire un Parquet ?"""
from pathlib import Path

from src.data_engineering.spark_utils import get_spark

p = Path(r"D:\smart-energy\data\interim\write_test")
spark = get_spark("test-write")
df = spark.createDataFrame([("A", 1.5), ("B", 2.5)], ["foyer", "kwh"])
df.write.mode("overwrite").parquet(p.as_uri())
print("Fichiers écrits :", [x.name for x in p.rglob("*")])
print("Relu :", spark.read.parquet(p.as_uri()).count(), "lignes")
spark.stop()
