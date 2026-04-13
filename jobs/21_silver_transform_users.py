from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("silver_users").getOrCreate()

bronze_path = "/warehouse/bronze/users"
silver_path = "/warehouse/silver/users"

df = spark.read.parquet(bronze_path)

# Trim string
df = df.withColumn("gender", F.trim("gender")) \
       .withColumn("address", F.trim("address"))

# Clean money fields
df = df.withColumn("per_capita_income", F.regexp_replace("per_capita_income", r"[$,]", "").cast("double")) \
       .withColumn("yearly_income", F.regexp_replace("yearly_income", r"[$,]", "").cast("double")) \
       .withColumn("total_debt", F.regexp_replace("total_debt", r"[$,]", "").cast("double"))

# Standardize gender
df = df.withColumn(
    "gender",
    F.when(F.lower("gender") == "male", "Male")
     .when(F.lower("gender") == "female", "Female")
     .otherwise(F.col("gender"))
)

# Remove duplicates
df = df.dropDuplicates()

df.write.mode("overwrite").parquet(silver_path)

print("DONE SILVER USERS")
spark.stop()
