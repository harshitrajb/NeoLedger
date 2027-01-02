import csv
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder
    .appName("NeoLedger-Hive-Delta-Parity")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

hive_path = "data/exports/hive_customers_bucketed"
delta_path = "data/processed/delta/hive_customers_from_hive"

hive_count = spark.read.format("orc").load(hive_path).count()
delta_count = spark.read.format("delta").load(delta_path).count()

status = "MATCH" if hive_count == delta_count else "MISMATCH"

report_path = Path("reports/hive_delta_parity.csv")

with report_path.open("w", newline="") as report_file:
    writer = csv.writer(report_file)
    writer.writerow(["source", "record_count", "parity_status"])
    writer.writerow(["Hive ORC", hive_count, status])
    writer.writerow(["Delta Lake", delta_count, status])

print(f"Hive ORC records: {hive_count}")
print(f"Delta records: {delta_count}")
print(f"Parity status: {status}")
print(f"Report saved: {report_path}")

spark.stop()

if status != "MATCH":
    raise ValueError("Hive-to-Delta record count mismatch")
