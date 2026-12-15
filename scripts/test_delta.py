"""Test Delta Lake : écriture, lecture, suppression (RGPD), historique."""
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

path = Path(r"D:\smart-energy\data\interim\delta_test")
uri = path.as_uri()

builder = (
    SparkSession.builder.master("local[4]").appName("test-delta")
    .config("spark.driver.memory", "4g")
    .config("spark.local.dir", r"D:\spark-temp")
    .config("spark.jars.ivy", r"D:\ivy-cache")
    .config("spark.jars.excludes", "org.apache.hadoop:hadoop-client-api,org.apache.hadoop:hadoop-client-runtime")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Spark :", spark.version)

df = spark.createDataFrame([("MAC1", 1.5), ("MAC2", 2.5), ("MAC3", 3.0)], ["foyer", "kwh"])
df.write.format("delta").mode("overwrite").save(uri)
print("Lignes écrites puis relues :", spark.read.format("delta").load(uri).count())

dt = DeltaTable.forPath(spark, uri)
dt.delete("foyer = 'MAC2'")  # simule un droit à l'effacement (RGPD)
print("Lignes après DELETE        :", spark.read.format("delta").load(uri).count())
dt.history().select("version", "operation").show()
print("Journal de transactions    :", sorted(p.name for p in (path / "_delta_log").iterdir()))
spark.stop()

