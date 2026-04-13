from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("bronze_ingest_cards").getOrCreate()

input_path = "file:///home/dloc/DE_Project/data/raw/cards_data.csv"
output_path = "/warehouse/bronze/cards"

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

print("DONE bronze cards")
spark.stop()
