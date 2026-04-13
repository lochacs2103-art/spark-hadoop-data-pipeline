from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    regexp_replace,
    to_date,
    when,
    lower,
    trim,
    split,
    size,
    lpad,
    concat_ws,
    lit
)

spark = SparkSession.builder \
    .appName("Silver Transform - Cards") \
    .getOrCreate()

# Read from Bronze
df = spark.read.parquet("/warehouse/bronze/cards")

# =========================
# SILVER CLEANING
# =========================

# 1) Clean numeric-like columns
df = (
    df.withColumn("id", col("id").cast("int"))
      .withColumn("client_id", col("client_id").cast("int"))
      .withColumn("num_cards_issued", col("num_cards_issued").cast("int"))
      .withColumn("year_pin_last_changed", col("year_pin_last_changed").cast("int"))
)

# 2) Clean money column: "$21600" -> 21600.0
df = df.withColumn(
    "credit_limit",
    regexp_replace(trim(col("credit_limit")), "[$,]", "").cast("double")
)

# 3) Normalize boolean flags
df = df.withColumn(
    "has_chip",
    when(lower(trim(col("has_chip"))).isin("yes", "y", "true", "1"), True)
    .when(lower(trim(col("has_chip"))).isin("no", "n", "false", "0"), False)
    .otherwise(None)
)

df = df.withColumn(
    "card_on_dark_web",
    when(lower(trim(col("card_on_dark_web"))).isin("yes", "y", "true", "1"), True)
    .when(lower(trim(col("card_on_dark_web"))).isin("no", "n", "false", "0"), False)
    .otherwise(None)
)

# 4) Clean acct_open_date
# Expected raw format: M/YYYY or MM/YYYY
# Convert safely to a real date using day = 01
parts = split(trim(col("acct_open_date")), "/")

df = df.withColumn(
    "acct_open_date",
    when(
        (col("acct_open_date").isNotNull()) &
        (size(parts) == 2) &
        (parts.getItem(0).rlike("^[0-9]{1,2}$")) &
        (parts.getItem(1).rlike("^[0-9]{4}$")),
        to_date(
            concat_ws(
                "/",
                lit("01"),
                lpad(parts.getItem(0), 2, "0"),
                parts.getItem(1)
            ),
            "dd/MM/yyyy"
        )
    ).otherwise(None)
)

# Optional: keep only sensible month values 1-12
df = df.withColumn(
    "acct_open_date",
    when(
        col("acct_open_date").isNotNull(),
        col("acct_open_date")
    ).otherwise(None)
)

# =========================
# WRITE TO SILVER
# =========================

df.write.mode("overwrite").parquet("/warehouse/silver/cards")

print("✅ Silver cards cleaned and written successfully")
