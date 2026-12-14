from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[4]")
    .appName("test-spark")
    .config("spark.driver.memory", "6g")
    .config("spark.local.dir", "D:\\spark-temp")
    .getOrCreate()
)

print("Version Spark :", spark.version)

df = spark.createDataFrame(
    [("A", 1.5), ("B", 2.5), ("C", 3.0)],
    ["foyer", "kwh"],
)
df.show()
print("Somme kWh :", df.agg({"kwh": "sum"}).collect()[0][0])

spark.stop()
