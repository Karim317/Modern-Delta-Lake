from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("DeltaLakeDependencyTest")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

print("Spark version:", spark.version)

data = [(1, "Laptop"), (2, "Keyboard")]
df = spark.createDataFrame(data, ["id", "product"])

path = "/opt/spark-data/delta_dependency_test"

df.write.format("delta").mode("overwrite").save(path)

result = spark.read.format("delta").load(path)
result.show()

print("DELTA LAKE TEST PASSED")

spark.stop()
