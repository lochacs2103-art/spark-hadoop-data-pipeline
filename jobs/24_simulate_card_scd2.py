from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, row_number, max as spark_max, concat
from pyspark.sql.window import Window
from pyspark.sql.types import BooleanType, DateType
import subprocess

spark = SparkSession.builder \
    .appName("simulate_card_scd2") \
    .getOrCreate()

DIM_CARD_PATH = "/warehouse/gold/dim_card"
TEMP_PATH = "/warehouse/gold/dim_card_tmp"

dim_card = spark.read.parquet(DIM_CARD_PATH)

print("=== CURRENT dim_card SCHEMA ===")
dim_card.printSchema()

if "card_id" not in dim_card.columns and "id" in dim_card.columns:
    dim_card = dim_card.withColumnRenamed("id", "card_id")

if "effective_from" not in dim_card.columns:
    if "acct_open_date" in dim_card.columns:
        dim_card = dim_card.withColumn("effective_from", col("acct_open_date").cast(DateType()))
    else:
        dim_card = dim_card.withColumn("effective_from", col("load_date").cast(DateType()))

if "effective_to" not in dim_card.columns:
    dim_card = dim_card.withColumn("effective_to", lit("9999-12-31").cast(DateType()))

if "is_current" not in dim_card.columns:
    dim_card = dim_card.withColumn("is_current", lit(True).cast(BooleanType()))

if "card_sk" not in dim_card.columns:
    w = Window.orderBy("card_id")
    dim_card = dim_card.withColumn("card_sk", row_number().over(w))

current_cards = dim_card.filter(col("is_current") == True)
sample_card = current_cards.orderBy("card_id").limit(1)

if sample_card.count() == 0:
    raise Exception("No current card found in dim_card to simulate SCD2 change.")

print("=== SAMPLE CARD TO CHANGE ===")
sample_card.show(truncate=False)

changed_card_id = sample_card.select("card_id").collect()[0]["card_id"]

old_target = dim_card.filter(
    (col("card_id") == changed_card_id) & (col("is_current") == True)
)

others = dim_card.filter(
    ~((col("card_id") == changed_card_id) & (col("is_current") == True))
)

old_target_closed = (
    old_target
    .withColumn("effective_to", lit("2020-12-31").cast(DateType()))
    .withColumn("is_current", lit(False).cast(BooleanType()))
)

max_sk = dim_card.select(spark_max("card_sk").alias("max_sk")).collect()[0]["max_sk"]
next_sk = 1 if max_sk is None else max_sk + 1

new_record = (
    sample_card
    .withColumn("card_sk", lit(next_sk))
    .withColumn("credit_limit", (col("credit_limit") + lit(1000.0)).cast("double"))
    .withColumn("card_type", concat(col("card_type"), lit("_UPGRADED")))
    .withColumn("effective_from", lit("2021-01-01").cast(DateType()))
    .withColumn("effective_to", lit(None).cast(DateType()))
    .withColumn("is_current", lit(True).cast(BooleanType()))
)

dim_card_scd2 = others.unionByName(old_target_closed).unionByName(new_record)

print("=== FINAL dim_card SCD2 ===")
dim_card_scd2.orderBy("card_id", "effective_from").show(20, truncate=False)

print(f"=== Writing temp output to {TEMP_PATH} ===")
dim_card_scd2.coalesce(1).write.mode("overwrite").parquet(TEMP_PATH)
print("✅ Temp dim_card SCD2 written")

print(f"=== Replacing {DIM_CARD_PATH} with temp output ===")
subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", DIM_CARD_PATH], check=False)
subprocess.run(["hdfs", "dfs", "-mv", TEMP_PATH, DIM_CARD_PATH], check=True)

print("✅ dim_card SCD2 replaced successfully")
print("🎉 simulate_card_scd2 completed successfully")

spark.stop()
