from google.cloud import bigquery
import os
from dotenv import load_dotenv

load_dotenv()

# Explicitly set credentials path if not in env
if "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.join(os.getcwd(), "gcp_key.json")

dataset_id = os.getenv("GCP_DATASET_ID", "retail_wh")
project_id = os.getenv("GCP_PROJECT_ID", "project-78ea2dea-b09c-43ce-84b")
client = bigquery.Client(project=project_id)
table_id = f"{project_id}.{dataset_id}.fact_sales"

try:
    client.get_table(table_id)  # Make an API request.
    print(f"Table {table_id} exists.")
except Exception as e:
    print(f"Table {table_id} not found: {e}")
