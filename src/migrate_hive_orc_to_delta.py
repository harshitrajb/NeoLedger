from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder
    .appName("NeoLedger-Hive-to-Delta")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

source_path = "data/exports/hive_customers_bucketed"
target_path = "data/processed/delta/hive_customers_from_hive"

customers = spark.read.format("orc").load(source_path)

record_count = customers.count()
print(f"Hive ORC records read: {record_count}")

if record_count != 100:
    raise ValueError(f"Expected 100 records, found {record_count}")

customers.write.format("delta").mode("errorifexists").save(target_path)

print(f"Delta migration completed: {target_path}")

spark.stop()
