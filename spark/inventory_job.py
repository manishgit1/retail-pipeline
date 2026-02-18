from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, when, lit, current_date, avg
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType
import os
import sys

def main():
    spark = SparkSession.builder \
        .appName("InventoryAnalytics") \
        .getOrCreate()

    # Configuration
    db_host = os.getenv("DB_HOST", "postgres")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "retail_db")
    db_user = os.getenv("DB_USER", "retail_user")
    db_password = os.getenv("DB_PASSWORD", "retail_password")
    
    jdbc_url = f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
    db_props = {
        "user": db_user, 
        "password": db_password, 
        "driver": "org.postgresql.Driver"
    }

    # 1. Read Sales Data (Fact Sales) - Filter for Today
    # Note: In a real batch job, we would pass the date as an argument. 
    # Here we default to current_date in DB or Spark.
    print("Reading Daily Sales and Dimensions...")
    sales_df = spark.read.jdbc(jdbc_url, "fact_sales", properties=db_props) \
        .filter(col("timestamp").cast("date") == current_date())
        
    product_df = spark.read.jdbc(jdbc_url, "dim_product", properties=db_props) \
        .select("product_id", "product_ref_id")
        
    store_df = spark.read.jdbc(jdbc_url, "dim_store", properties=db_props) \
        .select("store_id", "store_ref_id")

    # Join to get Ref IDs
    daily_sales_df = sales_df.join(product_df, "product_id") \
        .join(store_df, "store_id") \
        .groupBy("product_ref_id", "store_ref_id") \
        .agg(_sum("quantity").alias("daily_sales_quantity"))

    # 2. Read Inventory Snapshot (Beginning of Day)
    print("Reading Inventory Snapshot...")
    inventory_df = spark.read.jdbc(jdbc_url, "fact_inventory_snapshot", properties=db_props) \
        .filter(col("snapshot_date") == current_date()) \
        .select("product_ref_id", "store_ref_id", col("quantity_on_hand").alias("stock_at_hand_quantity"))

    # 3. Join Sales and Inventory
    # Full Outer Join to capture items with sales but no stock (error?) or stock but no sales.
    print("Calculating Metrics...")
    metrics_df = inventory_df.join(daily_sales_df, ["product_ref_id", "store_ref_id"], "full_outer") \
        .na.fill(0, ["daily_sales_quantity", "stock_at_hand_quantity"])

    # 4. Calculate KPIs
    # Sell-through Rate = Sales / (Sales + Stock)
    # Inventory Turnover = Sales / Stock (Daily proxy)
    
    metrics_df = metrics_df.withColumn("total_available", col("daily_sales_quantity") + col("stock_at_hand_quantity")) \
        .withColumn("sell_through_rate", 
                    when(col("total_available") > 0, col("daily_sales_quantity") / col("total_available"))
                    .otherwise(0.0)) \
        .withColumn("turnover_ratio",
                    when(col("stock_at_hand_quantity") > 0, col("daily_sales_quantity") / col("stock_at_hand_quantity"))
                    .otherwise(0.0))
                    
    # 5. Classification
    # Fast-Moving: Sell-through > 0.5 (Example)
    # Slow-Moving: Sell-through < 0.1
    # Stockout: Stock = 0 and Sales > 0 (or just Stock=0 if we look at snapshot)
    # Overstock: Turnover < 0.05 and Stock > 50
    
    metrics_df = metrics_df.withColumn("classification",
        when(col("stock_at_hand_quantity") == 0, "Stockout")
        .when(col("sell_through_rate") > 0.5, "Fast-Moving")
        .when(col("sell_through_rate") < 0.1, "Slow-Moving")
        .otherwise("Normal")
    )
    
    # Add Date
    metrics_df = metrics_df.withColumn("date", current_date())

    # 6. Write to DB
    print("Writing to inventory_metrics...")
    
    # Use the same Upsert logic pattern or simple Append for now since we have a unique constraint
    # We will use overwrite on Staging and then Insert/Update
    
    stg_table = "stg_inventory_metrics"
    target_table = "inventory_metrics"
    
    # We need to drop columns not in target if any (none here)
    final_df = metrics_df.select(
        "date", "product_ref_id", "store_ref_id", 
        "daily_sales_quantity", "stock_at_hand_quantity", 
        "sell_through_rate", "turnover_ratio", "classification"
    )
    
    # Write to Staging
    final_df.write.jdbc(jdbc_url, stg_table, mode="overwrite", properties=db_props)
    
    # Write to BigQuery
    project_id = os.getenv("GCP_PROJECT_ID")
    dataset_id = os.getenv("GCP_DATASET_ID")
    temp_bucket = os.getenv("GCP_TEMP_BUCKET")
    
    if project_id and dataset_id and temp_bucket:
        try:
            print(f"Writing to BigQuery: {project_id}.{dataset_id}.inventory_metrics")
            final_df.write \
                .format("bigquery") \
                .option("table", f"{project_id}.{dataset_id}.inventory_metrics") \
                .option("temporaryGcsBucket", temp_bucket) \
                .mode("append") \
                .save()
            print("BigQuery write successful.")
        except Exception as e:
            print(f"BigQuery write failed: {e}")
    else:
        print("Skipping BigQuery write: Missing GCP environment variables.")

    # Upsert via Driver
    try:
        # Connect directly
        # Note: PySpark doesn't expose a clean way to run arbitrary updates via JDBC DF writer.
        # We use the same trick as in etl_job.py if we want Upsert, or just use psycopg2 in driver.
        # Since this is a batch job, we can use psycopg2 in the driver for the SQL command.
        import psycopg2
        conn = psycopg2.connect(host=db_host, port=db_port, database=db_name, user=db_user, password=db_password)
        cursor = conn.cursor()
        
        upsert_query = f"""
        INSERT INTO {target_table} (date, product_ref_id, store_ref_id, daily_sales_quantity, stock_at_hand_quantity, sell_through_rate, turnover_ratio, classification)
        SELECT date, product_ref_id, store_ref_id, daily_sales_quantity, stock_at_hand_quantity, sell_through_rate, turnover_ratio, classification
        FROM {stg_table}
        ON CONFLICT (date, product_ref_id, store_ref_id) DO UPDATE SET
        daily_sales_quantity = EXCLUDED.daily_sales_quantity,
        stock_at_hand_quantity = EXCLUDED.stock_at_hand_quantity,
        sell_through_rate = EXCLUDED.sell_through_rate,
        turnover_ratio = EXCLUDED.turnover_ratio,
        classification = EXCLUDED.classification;
        """
        cursor.execute(upsert_query)
        conn.commit()
        print("Upsert completed successfully.")
        conn.close()
        
    except Exception as e:
        print(f"Upsert failed: {e}")
        # Driver side failure doesn't fail the Spark job unless we raise
        raise e

if __name__ == "__main__":
    main()
