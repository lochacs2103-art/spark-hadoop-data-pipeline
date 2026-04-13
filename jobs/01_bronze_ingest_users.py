from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("bronze_ingest_users").getOrCreate()

input_path = "file:///home/dloc/DE_Project/data/raw/users_data.csv"
output_path = "/warehouse/bronze/users"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(input_path)
)

df = (
    df.withColumn("ingestion_timestamp", F.current_timestamp())
      .withColumn("source_file", F.input_file_name())
      .withColumn("load_date", F.current_date())
)

df.write.mode("overwrite").partitionBy("load_date").parquet(output_path)

print("DONE bronze users")
spark.stop()
