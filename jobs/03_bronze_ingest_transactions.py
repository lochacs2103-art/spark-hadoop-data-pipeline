from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("bronze_ingest_transactions_safe")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

input_path = "file:///home/dloc/DE_Project/data/raw/transactions_data.csv"
output_path = "/warehouse/bronze/transactions"

# Đọc raw CSV theo kiểu an toàn cho file lớn:
# - header = True
# - inferSchema = False để giảm chi phí scan
# - tất cả cột vào Bronze như string trước
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("multiLine", False)
    .option("escape", "\"")
    .csv(input_path)
)

# Thêm metadata Bronze
df = (
    df.withColumn("ingestion_timestamp", F.current_timestamp())
      .withColumn("source_file", F.input_file_name())
      .withColumn("load_date", F.current_date())
)

print("=== TRANSACTIONS BRONZE SCHEMA ===")
df.printSchema()

print("=== SAMPLE ===")
df.show(5, truncate=False)

print("=== ROW COUNT START ===")
print(df.count())

# Giảm số lượng task/file ghi ra HDFS
# Nếu máy yếu hoặc HDFS local yếu, dùng coalesce(1) hoặc coalesce(2)
# Nếu dữ liệu khá lớn nhưng vẫn muốn song song chút, dùng coalesce(4)
df_out = df.coalesce(2)

# Ghi Bronze
df_out.write.mode("overwrite").partitionBy("load_date").parquet(output_path)

print("DONE bronze transactions safe")
spark.stop()
