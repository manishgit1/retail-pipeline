from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, md5, concat_ws, year, month, dayofmonth, hour, date_format, from_utc_timestamp, when, lit, to_json, struct
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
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
        StructField("transaction_ref_id", StringType(), True),
        StructField("store_ref_id", StringType(), True),
        StructField("store_name", StringType(), True),
        StructField("store_city", StringType(), True),
        StructField("product_ref_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("customer_ref_id", StringType(), True),
        StructField("customer_first_name", StringType(), True),
        StructField("customer_last_name", StringType(), True),
        StructField("customer_email", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("discount", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("timestamp", StringType(), True)
    ])
    
    # Configuration
    import os
    import socket
    
    kafka_host = os.getenv("KAFKA_HOST", "kafka")
    kafka_port = os.getenv("KAFKA_PORT", "29092")
    
    try:
        kafka_ip = socket.gethostbyname(kafka_host)
        kafka_bootstrap_servers = f"{kafka_ip}:{kafka_port}"
    except Exception:
        # Fallback to getent if socket resolution fails (common in some Docker environments)
        try:
             import subprocess
             result = subprocess.check_output(["getent", "hosts", kafka_host]).decode().split()[0]
             kafka_bootstrap_servers = f"{result}:{kafka_port}"
             print(f"Resolved {kafka_host} to {result} using getent")
        except Exception as e:
             print(f"Failed to resolve {kafka_host}: {e}")
             kafka_bootstrap_servers = f"{kafka_host}:{kafka_port}"

    kafka_topic = os.getenv("KAFKA_TOPIC", "transactions")
    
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
    db_host = os.getenv("DB_HOST", "postgres")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "retail_db")
    
    jdbc_url = f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
    
    db_props = {
        "user": os.getenv("DB_USER", "retail_user"), 
        "password": os.getenv("DB_PASSWORD", "retail_password"), 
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
             # Match schema of dq_errors table
             df.select("transaction_ref_id", "original_payload", "error_reason", "ingestion_timestamp") \
               .write \
               .format("jdbc") \
               .option("url", jdbc_url) \
               .option("dbtable", "dq_errors") \
               .option("user", os.getenv("DB_USER", "retail_user")) \
               .option("password", os.getenv("DB_PASSWORD", "retail_password")) \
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
            project_id = os.getenv("GCP_PROJECT_ID", "project-78ea2dea-b09c-43ce-84b")
            dataset_id = os.getenv("GCP_DATASET_ID", "retail_wh") # Assuming retail_wh dataset
            
            # BigQuery Table: project.dataset.table
            bq_table = f"{project_id}.{dataset_id}.{table_name}"
            
            df.write \
                .format("bigquery") \
                .option("table", bq_table) \
                .option("project", project_id) \
                .option("parentProject", project_id) \
                .option("temporaryGcsBucket", os.getenv("GCP_TEMP_BUCKET", "dataproc-temp-us-central1-432553263056-local")) \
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
             print(f"Failed to write {table_name} to BigQuery: {e}")
             raise e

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

        # Rule 2: Transaction Ref ID must not be null
        validated_df = validated_df.withColumn("error_reason",
            when(col("transaction_ref_id").isNull(), "Missing Transaction Ref ID")
            .otherwise(col("error_reason"))) \
            .withColumn("is_valid", when(col("transaction_ref_id").isNull(), False).otherwise(col("is_valid")))
            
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
        batch_df = valid_df.drop("is_valid", "error_reason", "original_payload")
        
        # --- Dimensions Logic ---
        
        # 1. Dim Customer
        dim_customer_source = batch_df.select(
            col("customer_ref_id"),
            col("customer_first_name").alias("first_name"),
            col("customer_last_name").alias("last_name"),
            col("customer_email").alias("email")
        ).distinct()
        
        # Upsert Customer (Logic: Insert if not exists, do nothing if exists - Ref ID is unique)
        # Note: For strict Upsert we need to handle updates. Here we assume immutable dimension attributes for simplicity or SCD Type 1
        write_to_pg_upsert(dim_customer_source, "dim_customer", "customer_ref_id")
        write_to_bigquery(dim_customer_source, "dim_customer")
        
        # 2. Dim Product
        dim_product_source = batch_df.select(
            col("product_ref_id"),
            col("product_name").alias("name"),
            col("product_category").alias("category"),
            col("unit_price")
        ).distinct()
        write_to_pg_upsert(dim_product_source, "dim_product", "product_ref_id")
        write_to_bigquery(dim_product_source, "dim_product")
        
        # 3. Dim Store
        dim_store_source = batch_df.select(
            col("store_ref_id"),
            col("store_name").alias("name"),
            col("store_city").alias("city")
        ).distinct()
        write_to_pg_upsert(dim_store_source, "dim_store", "store_ref_id")
        write_to_bigquery(dim_store_source, "dim_store")
        
        # 4. Dim Time
        dim_time_source = batch_df.select("timestamp").distinct() \
            .withColumn("time_id", md5(col("timestamp").cast("string"))) \
            .withColumn("year", year("timestamp")) \
            .withColumn("month", month("timestamp")) \
            .withColumn("day", dayofmonth("timestamp")) \
            .withColumn("hour", hour("timestamp")) \
            .withColumn("day_of_week", date_format("timestamp", "EEEE")) \
            .dropDuplicates(["time_id"]) \
            .select("time_id", "timestamp", "year", "month", "day", "hour", "day_of_week")
        write_to_pg_upsert(dim_time_source, "dim_time", "time_id")
        write_to_bigquery(dim_time_source, "dim_time")

        # --- Lookup IDs for Fact Table ---
        # Since we just upserted, we can query the Dimension tables to get the generated Serial IDs.
        # However, Spark-JDBC is read-only or append-only efficiently. Reading back large tables is slow.
        # Optimization: Since we are in a 'rewrite' mode, we will do a trick:
        # We will assume that for the purpose of this fast implementation, we can do a lookup using JDBC read.
        # In production, this would be cached or handled via a lookup service / broadcast join if small.
        
        # Read back dimensions (selecting only Ref ID and PK)
        
        # Helper to read table
        def read_dim(table, ref_col, pk_col):
            return spark.read \
                .format("jdbc") \
                .option("url", jdbc_url) \
                .option("dbtable", f"(SELECT {ref_col}, {pk_col} FROM {table}) as tmp") \
                .option("user", db_props["user"]) \
                .option("password", db_props["password"]) \
                .option("driver", db_props["driver"]) \
                .load()

        cust_lookup = read_dim("dim_customer", "customer_ref_id", "customer_id")
        prod_lookup = read_dim("dim_product", "product_ref_id", "product_id")
        store_lookup = read_dim("dim_store", "store_ref_id", "store_id")
        
        # Join Back to Batch
        # Note: batch_df is small (micro-batch), dimension lookups might be large.
        # We should broadcast the lookups if they were small, but they grow.
        # For this scaler, simple join is fine.
        
        fact_sales = batch_df \
            .join(cust_lookup, "customer_ref_id") \
            .join(prod_lookup, "product_ref_id") \
            .join(store_lookup, "store_ref_id") \
            .withColumn("time_id", md5(col("timestamp").cast("string"))) \
            .select(
                "transaction_ref_id",
                "customer_id",
                "product_id",
                "store_id",
                "time_id",
                "quantity",
                "amount",
                "discount",
                "ingestion_timestamp",
                "timestamp"
            )

        try:
            # Write Fact
            # We use Upsert logic on Transaction Ref ID to ensure exactly-once semantics if re-processed
            # But fact_sales uses Serial PK. We need to handle the mapping?
            # actually, write_to_pg_upsert handles it if we define the key correctly.
            # But fact_sales has transaction_id (serial) and transaction_ref_id (unique).
            # write_to_pg_upsert uses the content of dataframe to match.
            # We won't have transaction_id in the dataframe. That's auto-generated.
            # So we should match on transaction_ref_id.
            
            # NOTE: The current write_to_pg_upsert function tries to insert ALL columns in the DF.
            # And it expects the target table to have those columns.
            # fact_sales has transaction_id (Serial). We should NOT pass it.
            # Our DF does not have transaction_id. Good.
            # But on INSERT, PG will generate it.
            # On UPDATE, we don't need to touch it.
            # The UPSERT logic implemented previously:
            # INSERT INTO table (col1, col2) SELECT ... ON CONFLICT (key) DO UPDATE ...
            # This works for Serial columns if they are omitted from the column list.
            
            write_to_pg_upsert(fact_sales, "fact_sales", "transaction_ref_id")
            
            # BigQuery Transformation (Include Ref IDs for Joins)
            fact_sales_bq = batch_df \
                .join(cust_lookup, "customer_ref_id") \
                .join(prod_lookup, "product_ref_id") \
                .join(store_lookup, "store_ref_id") \
                .withColumn("time_id", md5(col("timestamp").cast("string"))) \
                .select(
                    "transaction_ref_id",
                    "customer_ref_id", # Needed for BQ Joins
                    "product_ref_id",  # Needed for BQ Joins
                    "store_ref_id",    # Needed for BQ Joins
                    "time_id",
                    "quantity",
                    "amount",
                    "discount",
                    "ingestion_timestamp",
                    "timestamp"
                )
            
            write_to_bigquery(fact_sales_bq, "fact_sales") 
            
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
