import os
from google.cloud import bigquery
from dotenv import load_dotenv

# Load env
if not load_dotenv("/home/manish/Desktop/data-project/.env"):
    print("Warning: .env not loaded")

PROJECT_ID = os.getenv("GCP_PROJECT_ID", "project-78ea2dea-b09c-43ce-84b")
DATASET_ID = os.getenv("GCP_DATASET_ID", "retail_wh")

print(f"Project: {PROJECT_ID}, Dataset: {DATASET_ID}")

try:
    client = bigquery.Client(project=PROJECT_ID)

    query = f"""
    SELECT 
        COUNT(*) as total_rows,
        COUNTIF(amount IS NULL) as null_amount_count,
        # BigQuery FLOAT64 has NaN. DECIMAL/NUMERIC does not have NaN but can be NULL.
        # Let's check type if possible, or just check NULL.
        SUM(amount) as total_revenue,
        CURRENT_DATE() as today_date
    FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales`
    WHERE DATE(timestamp) = CURRENT_DATE()
    """
    
    print("Running query...")
    query_job = client.query(query) 
    rows = query_job.result()
    
    for row in rows:
        print(f"Total Rows Today: {row.total_rows}")
        print(f"Null Amount Count: {row.null_amount_count}")
        print(f"Total Revenue: {row.total_revenue}")
        print(f"Today Date: {row.today_date}")

    print("\n--- Inspecting First 5 Rows ---")
    query_sample = f"""
    SELECT transaction_ref_id, amount, timestamp 
    FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales`
    WHERE DATE(timestamp) = CURRENT_DATE()
    LIMIT 5
    """
    rows_sample = client.query(query_sample).result()
    for row in rows_sample:
        print(dict(row))
        
except Exception as e:
    print(f"Error: {e}")
