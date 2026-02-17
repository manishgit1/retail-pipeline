from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, md5, concat_ws, year, month, dayofmonth, hour, date_format, from_utc_timestamp, when, lit, to_json, struct
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import sys

def main():
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("StructuredETL") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "20") \
        .getOrCreate()
    
    # Define Schema for input JSON from Kafka
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("timestamp", StringType(), True)
    ])
    
    # Configuration
    import socket
    kafka_host = "kafka"
    kafka_port = "29092"
    
    try:
        kafka_ip = socket.gethostbyname(kafka_host)
        kafka_bootstrap_servers = f"{kafka_ip}:{kafka_port}"
    except Exception:
        kafka_bootstrap_servers = f"{kafka_host}:{kafka_port}"

    kafka_topic = "transactions"
    
    print(f"Reading data from Kafka topic: {kafka_topic}")
    
    # Extract - Switch to readStream
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Transform
    json_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    # Base Transformation
    base_df = json_df \
        .withColumn("ingestion_timestamp", from_utc_timestamp(current_timestamp(), "Asia/Kathmandu")) \
        .withColumn("amount", col("amount").cast(DoubleType())) \
        .withColumn("timestamp", from_utc_timestamp(col("timestamp").cast(TimestampType()), "Asia/Kathmandu"))

    # Define Postgres Connection Properties
    jdbc_url = "jdbc:postgresql://postgres:5432/retail_db"
    db_props = {
        "user": "retail_user", 
        "password": "retail_password", 
        "driver": "org.postgresql.Driver"
    }

    def write_to_pg_upsert(df, table_name, primary_key):
        print(f"Upserting to {table_name}...")
        try:
            stg_table = f"stg_{table_name}"
            
            # Access Java Gateway for JDBC (Replaces psycopg2)
            sc = df.sparkSession.sparkContext
            gateway = sc._gateway
            
            # Explicitly load the driver class using the context classloader
            # This is necessary because --packages adds jars to a custom classloader
            jvm = gateway.jvm
            thread = jvm.java.lang.Thread
            loader = thread.currentThread().getContextClassLoader()
            driver_class = loader.loadClass("org.postgresql.Driver")
            driver = driver_class.newInstance()
            
            # Create properties
            props = jvm.java.util.Properties()
            props.setProperty("user", db_props["user"])
            props.setProperty("password", db_props["password"])
            
            # Connect directly via Driver, bypassing DriverManager checks
            conn = driver.connect(jdbc_url, props)
            stmt = conn.createStatement()
            
            try:
                # 1. Truncate Staging Table
                print(f"Truncating {stg_table}...")
                stmt.execute(f"TRUNCATE TABLE {stg_table}")
                
                # 2. Write to Staging (Append) using Spark's JDBC Writer
                df.write.jdbc(jdbc_url, stg_table, mode="append", properties=db_props)
                
                # 3. Perform Upsert via SQL
                # Build Column List
                columns = [col for col in df.columns]
                columns_str = ", ".join(columns)
                excluded_str = ", ".join([f"{col} = EXCLUDED.{col}" for col in columns if col != primary_key])
                
                upsert_query = f"""
                INSERT INTO {table_name} ({columns_str})
                SELECT DISTINCT ON ({primary_key}) {columns_str} FROM {stg_table}
                ON CONFLICT ({primary_key}) DO UPDATE SET
                {excluded_str};
                """
                
                print(f"Executing upsert on {table_name}...")
                stmt.execute(upsert_query)
                
            finally:
                stmt.close()
                conn.close()
            
            print(f"Successfully upserted to {table_name}")
        except Exception as e:
            print(f"Failed to upsert to {table_name}: {e}")
            raise e

    def write_to_dq_errors(df):
        print("Writing to dq_errors...")
        try:
             df.select("transaction_id", "original_payload", "error_reason", "ingestion_timestamp") \
               .write \
               .format("jdbc") \
               .option("url", jdbc_url) \
               .option("dbtable", "dq_errors") \
               .option("user", "retail_user") \
               .option("password", "retail_password") \
               .option("driver", "org.postgresql.Driver") \
               .mode("append") \
               .save()
             print("Successfully wrote to dq_errors")
        except Exception as e:
            print(f"Failed to write to dq_errors: {e}")

    def write_to_bigquery(df, table_name):
        print(f"Writing {table_name} to BigQuery...")
        try:
            # GCP Project ID
            project_id = "project-78ea2dea-b09c-43ce-84b"
            dataset_id = "retail_wh" # Assuming retail_wh dataset
            
            # BigQuery Table: project.dataset.table
            bq_table = f"{project_id}.{dataset_id}.{table_name}"
            
            df.write \
                .format("bigquery") \
                .option("table", bq_table) \
                .option("project", project_id) \
                .option("parentProject", project_id) \
                .option("temporaryGcsBucket", "dataproc-temp-us-central1-432553263056-local") \
                .option("writeMethod", "DIRECT") \
                .option("createDisposition", "CREATE_IF_NEEDED") \
                .mode("append") \
                .save()
                
            print(f"Successfully wrote {table_name} to BigQuery")
        except Exception as e:
             # Fallback or Error Logging
             print(f"Failed to write {table_name} to BigQuery: {e}")
             # We don't raise here to allow Postgres write to continue if BQ fails (Dual Write Strategy)
             # Or should we fail? For Production Hardening, we usually want consistency.
             # Let's just print error for now as this is a migration validation.
             pass

    def process_batch(batch_df, batch_id):
        print(f"Processing Batch ID: {batch_id} with {batch_df.count()} records")
        if batch_df.count() == 0:
             return
             
        # Cache batch for multiple uses
        batch_df.cache()
        
        # --- Data Quality Validation ---
        validated_df = batch_df \
            .withColumn("is_valid", lit(True)) \
            .withColumn("error_reason", lit(None).cast(StringType())) \
            .withColumn("original_payload", to_json(struct([col(c) for c in batch_df.columns if c != "ingestion_timestamp"])))

        # Rule 1: Amount must be > 0
        validated_df = validated_df.withColumn("error_reason", 
            when(col("amount") <= 0, "Invalid Amount: Must be positive")
            .otherwise(col("error_reason"))) \
            .withColumn("is_valid", when(col("amount") <= 0, False).otherwise(col("is_valid")))

        # Rule 2: Transaction ID must not be null
        validated_df = validated_df.withColumn("error_reason",
            when(col("transaction_id").isNull(), "Missing Transaction ID")
            .otherwise(col("error_reason"))) \
            .withColumn("is_valid", when(col("transaction_id").isNull(), False).otherwise(col("is_valid")))
            
        # Rule 3: Timestamp must not be null
        validated_df = validated_df.withColumn("error_reason",
            when(col("timestamp").isNull(), "Missing Timestamp")
            .otherwise(col("error_reason"))) \
            .withColumn("is_valid", when(col("timestamp").isNull(), False).otherwise(col("is_valid")))

        # Split
        error_df = validated_df.filter(col("is_valid") == False)
        valid_df = validated_df.filter(col("is_valid") == True)
        
        # Write Errors
        if error_df.count() > 0:
            print(f"Found {error_df.count()} invalid records. Writing to dq_errors.")
            write_to_dq_errors(error_df)
            
        if valid_df.count() == 0:
            print("No valid records in batch. Skipping processing.")
            batch_df.unpersist()
            return

        # Proceed with valid_df
        # We need to use valid_df for further processing, but existing logic uses 'batch_df' variable name.
        # Let's overwrite batch_df with valid_df (dropping aux columns)
        batch_df = valid_df.drop("is_valid", "error_reason", "original_payload")
        
        # --- Dimension: dim_customer ---
        dim_customer = batch_df.select("first_name", "last_name").distinct() \
            .withColumn("user_id", md5(concat_ws("", col("first_name"), col("last_name")))) \
            .dropDuplicates(["user_id"]) \
            .select("user_id", "first_name", "last_name")
        
        # --- Dimension: dim_product ---
        dim_product = batch_df.select("category").distinct() \
            .withColumnRenamed("category", "category_name") \
            .withColumn("category_id", md5(col("category_name"))) \
            .dropDuplicates(["category_id"]) \
            .select("category_id", "category_name")
            
        # --- Dimension: dim_time ---
        dim_time = batch_df.select("timestamp").distinct() \
            .withColumn("time_id", md5(col("timestamp").cast("string"))) \
            .withColumn("year", year("timestamp")) \
            .withColumn("month", month("timestamp")) \
            .withColumn("day", dayofmonth("timestamp")) \
            .withColumn("hour", hour("timestamp")) \
            .withColumn("day_of_week", date_format("timestamp", "EEEE")) \
            .dropDuplicates(["time_id"]) \
            .select("time_id", "timestamp", "year", "month", "day", "hour", "day_of_week")
    
        # --- Fact: fact_sales ---
        fact_sales = batch_df \
            .withColumn("user_id", md5(concat_ws("", col("first_name"), col("last_name")))) \
            .withColumn("category_name", col("category")) \
            .withColumn("category_id", md5(col("category_name"))) \
            .withColumn("time_id", md5(col("timestamp").cast("string"))) \
            .dropDuplicates(["transaction_id"]) \
            .select("transaction_id", "user_id", "category_id", "time_id", "amount", "ingestion_timestamp", "timestamp")

        try:
            write_to_pg_upsert(dim_customer, "dim_customer", "user_id")
            write_to_pg_upsert(dim_product, "dim_product", "category_id")
            write_to_pg_upsert(dim_time, "dim_time", "time_id")
            write_to_pg_upsert(fact_sales, "fact_sales", "transaction_id")
            
            # BigQuery Write (Dual Write for Migration)
            write_to_bigquery(dim_customer, "dim_customer")
            write_to_bigquery(dim_product, "dim_product")
            write_to_bigquery(dim_time, "dim_time")
            write_to_bigquery(fact_sales, "fact_sales")
            
        except Exception as e:
             print(f"Error in batch processing: {e}")
             raise e
             
        batch_df.unpersist()

    # Write Stream using foreachBatch
    query = base_df.writeStream \
        .foreachBatch(process_batch) \
        .trigger(availableNow=True) \
        .option("checkpointLocation", "/opt/bitnami/spark/work/checkpoints/etl_job") \
        .start()
        
    query.awaitTermination()

if __name__ == "__main__":
    main()
