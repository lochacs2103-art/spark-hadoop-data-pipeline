from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    row_number,
    year,
    month,
    dayofmonth,
    date_format,
    to_date,
    trim,
    lower,
    when
)
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("Gold Layer - Star Schema") \
    .getOrCreate()

# =========================================================
# READ SILVER
# =========================================================
users = spark.read.parquet("/warehouse/silver/users")
cards = spark.read.parquet("/warehouse/silver/cards")
tx = spark.read.parquet("/warehouse/silver/transactions")

# =========================================================
# 1) DIM CLIENT (TYPE 1)
# =========================================================
dim_client = (
    users
    .select(
        col("id").cast("int").alias("client_id"),
        col("current_age").cast("int").alias("current_age"),
        col("retirement_age").cast("int").alias("retirement_age"),
        col("birth_year").cast("int").alias("birth_year"),
        col("birth_month").cast("int").alias("birth_month"),
        col("gender"),
        col("address"),
        col("latitude").cast("double").alias("latitude"),
        col("longitude").cast("double").alias("longitude"),
        col("per_capita_income").cast("double").alias("per_capita_income"),
        col("yearly_income").cast("double").alias("yearly_income"),
        col("total_debt").cast("double").alias("total_debt"),
        col("credit_score").cast("int").alias("credit_score"),
        col("num_credit_cards").cast("int").alias("num_credit_cards")
    )
    .where(col("client_id").isNotNull())
    .dropDuplicates(["client_id"])
)

# =========================================================
# 2) DIM MERCHANT (TYPE 1)
# BUSINESS KEY = merchant_id
# =========================================================
dim_merchant_base = (
    tx
    .select(
        trim(lower(col("merchant_id"))).alias("merchant_id"),
        trim(lower(col("merchant_city"))).alias("merchant_city"),
        trim(lower(col("merchant_state"))).alias("merchant_state"),
        trim(col("zip")).alias("zip"),
        trim(col("mcc")).alias("mcc")
    )
    .where(col("merchant_id").isNotNull())
    .dropDuplicates(["merchant_id"])
)

merchant_window = Window.orderBy("merchant_id")

dim_merchant = (
    dim_merchant_base
    .withColumn("merchant_sk", row_number().over(merchant_window))
    .select(
        "merchant_sk",
        "merchant_id",
        "merchant_city",
        "merchant_state",
        "zip",
        "mcc"
    )
)

# =========================================================
# 3) DIM DATE
# =========================================================
dim_date_base = (
    tx
    .select(to_date(col("date")).alias("full_date"))
    .where(col("full_date").isNotNull())
    .dropDuplicates(["full_date"])
)

date_window = Window.orderBy("full_date")

dim_date = (
    dim_date_base
    .withColumn("date_sk", row_number().over(date_window))
    .withColumn("year", year(col("full_date")))
    .withColumn("month", month(col("full_date")))
    .withColumn("day", dayofmonth(col("full_date")))
    .withColumn("year_month", date_format(col("full_date"), "yyyy-MM"))
    .withColumn("day_name", date_format(col("full_date"), "E"))
    .withColumn("month_name", date_format(col("full_date"), "MMMM"))
    .select(
        "date_sk",
        "full_date",
        "year",
        "month",
        "day",
        "year_month",
        "day_name",
        "month_name"
    )
)

# =========================================================
# 4) DIM CARD (SCD TYPE 2 - INITIAL LOAD)
# =========================================================
card_window = Window.orderBy("card_id")

dim_card = (
    cards
    .select(
        col("id").cast("int").alias("card_id"),
        col("client_id").cast("int").alias("client_id"),
        col("card_brand"),
        col("card_type"),
        col("card_number").cast("long").alias("card_number"),
        col("has_chip").cast("boolean").alias("has_chip"),
        col("num_cards_issued").cast("int").alias("num_cards_issued"),
        col("credit_limit").cast("double").alias("credit_limit"),
        col("acct_open_date").cast("date").alias("acct_open_date"),
        col("year_pin_last_changed").cast("int").alias("year_pin_last_changed"),
        col("card_on_dark_web").cast("boolean").alias("card_on_dark_web")
    )
    .where(col("card_id").isNotNull())
    .dropDuplicates(["card_id"])
    .withColumn("card_sk", row_number().over(card_window))
    .withColumn(
        "effective_from",
        when(col("acct_open_date").isNotNull(), col("acct_open_date"))
        .otherwise(lit("1900-01-01").cast("date"))
    )
    .withColumn("effective_to", lit("9999-12-31").cast("date"))
    .withColumn("is_current", lit(True))
    .select(
        "card_sk",
        "card_id",
        "client_id",
        "card_brand",
        "card_type",
        "card_number",
        "has_chip",
        "num_cards_issued",
        "credit_limit",
        "acct_open_date",
        "year_pin_last_changed",
        "card_on_dark_web",
        "effective_from",
        "effective_to",
        "is_current"
    )
)

# =========================================================
# 5) FACT TRANSACTIONS
# REUSE DATAFRAMES IN MEMORY, DO NOT READ GOLD AGAIN
# =========================================================
dim_client_gold = dim_client
dim_merchant_gold = dim_merchant
dim_date_gold = dim_date
dim_card_gold = dim_card

tx_prepared = (
    tx
    .select(
        col("id").alias("transaction_id"),
        col("client_id").cast("int").alias("tx_client_id"),
        col("card_id").cast("int").alias("tx_card_id"),
        col("date").cast("timestamp").alias("transaction_ts"),
        to_date(col("date")).alias("tx_date"),
        col("amount").cast("double").alias("amount"),
        col("use_chip"),
        col("errors"),
        col("ingestion_timestamp"),
        col("source_file"),
        col("load_date"),
        trim(lower(col("merchant_id"))).alias("m_id")
    )
)

dim_merchant_prepared = (
    dim_merchant_gold
    .select(
        col("merchant_sk"),
        trim(lower(col("merchant_id"))).alias("m_id")
    )
)

fact_transactions = (
    tx_prepared.alias("t")
    .join(
        dim_card_gold.alias("c"),
        (
            (col("t.tx_card_id") == col("c.card_id")) &
            (col("t.tx_date") >= col("c.effective_from")) &
            (col("t.tx_date") <= col("c.effective_to"))
        ),
        "left"
    )
    .join(
        dim_client_gold.alias("u"),
        col("t.tx_client_id") == col("u.client_id"),
        "left"
    )
    .join(
        dim_merchant_prepared.alias("m"),
        col("t.m_id") == col("m.m_id"),
        "left"
    )
    .join(
        dim_date_gold.alias("d"),
        col("t.tx_date") == col("d.full_date"),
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

# =========================================================
# 6) WRITE GOLD
# WRITE ONLY AFTER ALL DATAFRAMES ARE READY
# =========================================================
dim_client.coalesce(1).write.mode("overwrite").parquet("/warehouse/gold/dim_client")
print("✅ dim_client written")

dim_merchant.coalesce(1).write.mode("overwrite").parquet("/warehouse/gold/dim_merchant")
print("✅ dim_merchant written")

dim_date.coalesce(1).write.mode("overwrite").parquet("/warehouse/gold/dim_date")
print("✅ dim_date written")

dim_card.coalesce(1).write.mode("overwrite").parquet("/warehouse/gold/dim_card")
print("✅ dim_card written")

fact_transactions.coalesce(1).write.mode("overwrite").parquet("/warehouse/gold/fact_transactions")
print("✅ fact_transactions written")

print("🎉 Gold layer completed successfully")
spark.stop()
