from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("NeoLedger") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

print("NeoLedger Spark is working!")

spark.stop()
