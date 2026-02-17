from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_json, struct
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import sys

def main():
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("StructuredETL") \
        .getOrCreate()
    
    # Define Schema for input CSV
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("amount", StringType(), True), # Reading as string to handle potential fast-fail, then cast
        StructField("timestamp", StringType(), True)
    ])
    
    # Configuration (In production, load from config file or args)
    input_path = "/opt/bitnami/spark/work/datasets/sales_large.csv" # Mapped path in spark container
    # Note: Spark container volume mapping needs to be verified. 
    # In docker-compose, ./spark is mapped to /opt/bitnami/spark/work. 
    # ./datasets is NOT mapped to spark container by default in the original docker-compose.
    # We might need to user to update docker-compose or we use the 'spark' dir for datasets too.
    # For now, I will assume we might need to move datasets or update docker-compose. 
    # Let's check docker-compose again before finalizing this path.
    # Actually, looking at previous view_file of docker-compose:
    # spark-master volumes: - ./spark:/opt/bitnami/spark/work
    # So we should put the dataset in ./spark/datasets or map ./datasets.
    # I will write the code assuming /opt/bitnami/spark/work/datasets/sales_large.csv and I will ensure the file is there.
    
    kafka_bootstrap_servers = "kafka:29092"
    kafka_topic = "transactions"

    print("Reading data from", input_path)
    
    # Extract
    df = spark.read.csv(input_path, header=True, schema=schema)
    
    # Transform
    # 1. Cast amount to Double
    # 2. Add ingestion timestamp
    transformed_df = df.withColumn("amount", col("amount").cast(DoubleType())) \
        .withColumn("ingested_at", current_timestamp())
    
    print("Transformed Data Preview:")
    transformed_df.show(5)
    
    # Load to Kafka
    # Spark Structuered Streaming or Batch? 
    # The requirement seems to be a batch triggered by Airflow.
    
    # Construct key/value for Kafka
    # Key = transaction_id, Value = JSON string of all columns
    kafka_df = transformed_df.select(
        col("transaction_id").alias("key"),
        to_json(struct([col(c) for c in transformed_df.columns])).alias("value")
    )
    
    print("Writing to Kafka topic:", kafka_topic)
    
    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("topic", kafka_topic) \
        .save()
        
    print("Job Finished Successfully")
    spark.stop()

if __name__ == "__main__":
    main()
