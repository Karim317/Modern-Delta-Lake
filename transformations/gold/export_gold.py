
import os

from pyspark.sql import SparkSession

# --------------------------------------------------
# 1. Create Spark session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("NYCTaxiGoldExport")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "http://host.docker.internal:9000"
    )
    .config(
        "spark.hadoop.fs.s3a.access.key",
        os.environ["MINIO_ROOT_USER"]
    )
    .config(
        "spark.hadoop.fs.s3a.secret.key",
        os.environ["MINIO_ROOT_PASSWORD"]
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# --------------------------------------------------
# 2. Define paths
# --------------------------------------------------

GOLD_BASE_PATH = "s3a://taxi-lakehouse/gold"
OUTPUT_BASE_PATH = "/opt/spark-data/processed"

tables = [
    "daily_metrics",
    "hourly_demand",
    "payment_analysis",
    "pickup_location_metrics",
]

# --------------------------------------------------
# 3. Export Gold tables
# --------------------------------------------------

for table in tables:
    print(f"Exporting {table}...")

    df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/{table}")
    )

    output_path = f"{OUTPUT_BASE_PATH}/{table}"

    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"{table}: {df.count()} records exported.")

print("\nGOLD EXPORT COMPLETED")
print(f"Output directory: {OUTPUT_BASE_PATH}")

spark.stop()
