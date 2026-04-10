from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

# Create Spark session
spark = SparkSession.builder \
    .appName("Sales Data Pipeline") \
    .getOrCreate()

# Read CSV
df = spark.read.csv("data/sales.csv", header=True, inferSchema=True)

# Show data
print("Original Data:")
df.show()

# Filter invalid data (amount > 0)
df_filtered = df.filter(col("amount") > 0)

# Aggregation: total sales per city
df_grouped = df_filtered.groupBy("city") \
    .agg(sum("amount").alias("total_sales"))

print("Aggregated Data:")
df_grouped.show()

# Save output
#df_grouped.write.mode("overwrite").parquet("output/sales_parquet")
df_grouped.toPandas().to_csv("output/sales_output.csv",index=False)

print("Data saved successfully!")

spark.stop()