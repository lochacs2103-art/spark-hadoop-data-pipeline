from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("rebuild_fact_transactions") \
    .getOrCreate()

# =========================================================
# PATHS
# =========================================================
SILVER_TX_PATH = "/warehouse/silver/transactions"
DIM_CLIENT_PATH = "/warehouse/gold/dim_client"
DIM_CARD_PATH = "/warehouse/gold/dim_card"
DIM_MERCHANT_PATH = "/warehouse/gold/dim_merchant"
DIM_DATE_PATH = "/warehouse/gold/dim_date"
FACT_OUTPUT_PATH = "/warehouse/gold/fact_transactions"

# =========================================================
# READ
# =========================================================
tx = spark.read.parquet(SILVER_TX_PATH)
dim_client = spark.read.parquet(DIM_CLIENT_PATH)
dim_card = spark.read.parquet(DIM_CARD_PATH)
dim_merchant = spark.read.parquet(DIM_MERCHANT_PATH)
dim_date = spark.read.parquet(DIM_DATE_PATH)

print("=== tx schema ===")
tx.printSchema()

print("=== dim_card schema ===")
dim_card.printSchema()

# =========================================================
# STANDARDIZE COLUMN NAMES
# =========================================================
# transactions:
# silver tx has:
# id, date, client_id, card_id, amount, use_chip, merchant_id, ...
tx = (
    tx
    .withColumnRenamed("id", "transaction_id")
    .withColumnRenamed("date", "transaction_ts")
)

# dim_card business key
if "card_id" not in dim_card.columns and "id" in dim_card.columns:
    dim_card = dim_card.withColumnRenamed("id", "card_id")

# dim_client business key
if "client_id" not in dim_client.columns and "id" in dim_client.columns:
    dim_client = dim_client.withColumnRenamed("id", "client_id")

# dim_merchant business key
if "merchant_id" not in dim_merchant.columns and "id" in dim_merchant.columns:
    dim_merchant = dim_merchant.withColumnRenamed("id", "merchant_id")

# dim_date join key
# giả định dim_date có full_date hoặc date
if "full_date" in dim_date.columns:
    dim_date_key = "full_date"
elif "date" in dim_date.columns:
    dim_date_key = "date"
else:
    raise Exception("dim_date must contain either 'full_date' or 'date' column.")

# =========================================================
# CHECK SCD2 COLUMNS
# =========================================================
required_scd2_cols = {"card_sk", "card_id", "effective_from", "effective_to", "is_current"}
missing = required_scd2_cols - set(dim_card.columns)
if missing:
    raise Exception(f"dim_card missing SCD2 columns: {missing}")

# =========================================================
# TEMPORAL JOIN fact -> dim_card
# condition:
# tx.card_id = dim_card.card_id
# and transaction date between effective_from and effective_to
# if effective_to is null => current row
# =========================================================
fact_transactions = (
    tx.alias("t")
    .join(
        dim_date.alias("d"),
        col("t.transaction_ts").cast("date") == col(f"d.{dim_date_key}").cast("date"),
        "left"
    )
    .join(
        dim_client.alias("u"),
        col("t.client_id") == col("u.client_id"),
        "left"
    )
    .join(
        dim_card.alias("c"),
        (
            (col("t.card_id") == col("c.card_id")) &
            (col("t.transaction_ts").cast("date") >= col("c.effective_from")) &
            (
                col("c.effective_to").isNull() |
                (col("t.transaction_ts").cast("date") <= col("c.effective_to"))
            )
        ),
        "left"
    )
    .join(
        dim_merchant.alias("m"),
        col("t.merchant_id") == col("m.merchant_id"),
        "left"
    )
    .select(
        col("t.transaction_id"),
        col("d.date_sk").alias("date_sk"),
        col("u.client_id").alias("client_id"),
        col("c.card_sk").alias("card_sk"),
        col("m.merchant_sk").alias("merchant_sk"),
        col("t.transaction_ts"),
        col("t.amount"),
        col("t.use_chip"),
        col("t.errors"),
        col("t.ingestion_timestamp"),
        col("t.source_file"),
        col("t.load_date")
    )
)

print("=== rebuilt fact_transactions ===")
fact_transactions.show(20, truncate=False)

fact_transactions.coalesce(1).write.mode("overwrite").parquet(FACT_OUTPUT_PATH)

print("✅ fact_transactions rebuilt successfully")
spark.stop()
