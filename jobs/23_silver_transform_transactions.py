from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    regexp_replace,
    trim,
    coalesce,
    to_timestamp
)

spark = SparkSession.builder \
    .appName("Silver Transform - Transactions") \
    .getOrCreate()

# Read from Bronze
df = spark.read.parquet("/warehouse/bronze/transactions")

# =========================================================
# SILVER CLEANING
# =========================================================
# Principle:
# - standardize data types
# - do not invent values
# - only parse known timestamp formats
# - invalid rows remain NULL, not silently altered

# 1) Standardize key columns
df = (
    df.withColumn("id", trim(col("id")).cast("long"))
      .withColumn("client_id", trim(col("client_id")).cast("int"))
      .withColumn("card_id", trim(col("card_id")).cast("int"))
)

# 2) Clean amount
df = df.withColumn(
    "amount",
    regexp_replace(trim(col("amount")), "[$,]", "").cast("double")
)

# 3) Parse transaction timestamp safely
# Keep only deterministic parsing; do not force legacy parser.
raw_date = trim(col("date"))

df = df.withColumn(
    "date",
    coalesce(
        to_timestamp(raw_date, "yyyy-MM-dd HH:mm:ss"),
        to_timestamp(raw_date, "yyyy-MM-dd HH:mm"),
        to_timestamp(raw_date, "MM/dd/yyyy HH:mm:ss"),
        to_timestamp(raw_date, "MM/dd/yyyy HH:mm"),
        to_timestamp(raw_date, "M/d/yyyy H:mm:ss"),
        to_timestamp(raw_date, "M/d/yyyy H:mm"),
        to_timestamp(raw_date, "M/d/yy H:mm:ss"),
        to_timestamp(raw_date, "M/d/yy H:mm")
    )
)

# 4) Standardize descriptive columns only by trimming
df = (
    df.withColumn("use_chip", trim(col("use_chip")))
      .withColumn("merchant_id", trim(col("merchant_id")).cast("string"))
      .withColumn("merchant_city", trim(col("merchant_city")))
      .withColumn("merchant_state", trim(col("merchant_state")))
      .withColumn("zip", trim(col("zip")).cast("string"))
      .withColumn("mcc", trim(col("mcc")).cast("string"))
      .withColumn("errors", trim(col("errors")))
)

# =========================================================
# WRITE TO SILVER
# =========================================================
df.coalesce(1).write.mode("overwrite").parquet("/warehouse/silver/transactions")

print("✅ Silver transactions cleaned and written successfully")
spark.stop()
