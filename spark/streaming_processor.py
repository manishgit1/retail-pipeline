from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Define schema for the incoming JSON data
schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])

def write_to_postgres(df, epoch_id):
    # JDBC URL for Postgres
    # Note: 'postgres' is the service name in docker-compose
    url = "jdbc:postgresql://postgres:5432/retail_db"
    properties = {
        "user": "retail_user",
        "password": "retail_password",
        "driver": "org.postgresql.Driver"
    }
    
    # Write mode append to add new rows
    df.write.jdbc(url=url, table="sales_dashboard", mode="append", properties=properties)

def main():
    spark = SparkSession.builder \
        .appName("RetailSalesStream") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0") \
        .config("spark.cores.max", "1") \
        .getOrCreate()

    # Read from Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "earliest") \
        .load()

    # Parse JSON data
    transaction_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

    # Aggregate data: Sales by Category with Watermarking and Windowing
    # 10-minute window, updating every 1 minute
    aggregated_df = transaction_df \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "10 minutes"),
            col("category")
        ) \
        .agg(
            sum("amount").alias("total_sales"),
            count("transaction_id").alias("transaction_count")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("category"),
            col("total_sales"),
            col("transaction_count")
        )

    # Write to Console (for debugging) and Postgres
    query = aggregated_df.writeStream \
        .outputMode("update") \
        .foreachBatch(write_to_postgres) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
