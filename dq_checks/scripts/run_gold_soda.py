from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, when
from soda.scan import Scan
from soda_sparkdf import SparkDataFrameDataSource

PROJECT_ROOT = Path("/home/dloc/DE_Project")
CHECKS_FILE = PROJECT_ROOT / "dq_checks" / "checks" / "gold_checks.yml"

spark = (
    SparkSession.builder
    .appName("gold_soda_scan")
    .getOrCreate()
)

# =========================================================
# READ GOLD DATA
# =========================================================
dim_card = spark.read.parquet("/warehouse/gold/dim_card")
dim_date = spark.read.parquet("/warehouse/gold/dim_date")
dim_merchant = spark.read.parquet("/warehouse/gold/dim_merchant")
fact_transactions = spark.read.parquet("/warehouse/gold/fact_transactions")

# =========================================================
# CREATE TEMP VIEWS FOR SODA
# =========================================================
dim_card.createOrReplaceTempView("dim_card")
dim_date.createOrReplaceTempView("dim_date")
dim_merchant.createOrReplaceTempView("dim_merchant")
fact_transactions.createOrReplaceTempView("fact_transactions")

# =========================================================
# EXTRA VIEW TO VALIDATE SCD2 LOGIC
# Rule: each card_id should have at most one current record
# =========================================================
current_card_violations = (
    dim_card.groupBy("card_id")
    .agg(
        spark_sum(
            when(col("is_current") == True, 1).otherwise(0)
        ).alias("current_count")
    )
    .filter(col("current_count") > 1)
)

current_card_violations.createOrReplaceTempView("dim_card_current_violations")

# =========================================================
# SET UP SODA SCAN
# =========================================================
data_source = SparkDataFrameDataSource.from_existing_session(
    session=spark,
    name="gold_spark"
)

scan = Scan()
scan.set_data_source_name("gold_spark")
scan.add_spark_session(spark, data_source_name="gold_spark")

with open(CHECKS_FILE, "r", encoding="utf-8") as f:
    scan.add_sodacl_yaml_str(f.read())

# =========================================================
# EXECUTE
# =========================================================
scan.execute()

print("\n=== SODA SUMMARY ===")
print(scan.get_logs_text())

if scan.has_check_fails() or scan.has_error_logs():
    raise SystemExit(1)

print("✅ Soda checks passed successfully")

spark.stop()
