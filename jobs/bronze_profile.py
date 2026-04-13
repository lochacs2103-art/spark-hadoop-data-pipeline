from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("bronze_profile").getOrCreate()

table_name = "users"

bronze_path = f"/warehouse/bronze/{table_name}"
table_summary_output = f"/warehouse/profiling/bronze/{table_name}/table_summary"
column_profile_output = f"/warehouse/profiling/bronze/{table_name}/column_profile"

# =========================
# READ DATA
# =========================
df = spark.read.parquet(bronze_path)

# =========================
# TABLE SUMMARY
# =========================
row_count = df.count()
column_count = len(df.columns)
distinct_row_count = df.distinct().count()
duplicate_row_count = row_count - distinct_row_count

table_summary_df = spark.createDataFrame([{
    "table_name": table_name,
    "row_count": row_count,
    "column_count": column_count,
    "distinct_row_count": distinct_row_count,
    "duplicate_row_count": duplicate_row_count
}]).withColumn("created_at", F.current_timestamp())

# 🔥 QUAN TRỌNG: GHI RA HDFS
table_summary_df.write.mode("overwrite").parquet(table_summary_output)

print("DONE table_summary")

# =========================
# COLUMN PROFILE (bản đơn giản)
# =========================
profile_rows = []

for col in df.columns:
    null_count = df.filter(F.col(col).isNull()).count()

    profile_rows.append({
        "column_name": col,
        "null_count": null_count
    })

column_profile_df = spark.createDataFrame(profile_rows) \
    .withColumn("created_at", F.current_timestamp())

# 🔥 QUAN TRỌNG: GHI RA HDFS
column_profile_df.write.mode("overwrite").parquet(column_profile_output)

print("DONE column_profile")

spark.stop()
