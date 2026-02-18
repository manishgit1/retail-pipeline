from google.cloud import bigquery
import os
from dotenv import load_dotenv

load_dotenv()

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET_ID = os.getenv("GCP_DATASET_ID")
CREDENTIALS_FILE = "gcp_key.json"

# Explicitly set credentials path if not set by load_dotenv (though library checks GOOGLE_APPLICATION_CREDENTIALS)
if "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = CREDENTIALS_FILE

def clear_bigquery():
    client = bigquery.Client(project=PROJECT_ID)
    dataset_ref = f"{PROJECT_ID}.{DATASET_ID}"
    
    print(f"Recreating dataset {dataset_ref}...")
    
    try:
        # Delete dataset and all its contents (tables)
        client.delete_dataset(dataset_ref, delete_contents=True, not_found_ok=True)
        print(f"Deleted dataset {dataset_ref}")
        
        # Recreate the dataset
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = "US"
        client.create_dataset(dataset)
        print(f"Created empty dataset {dataset_ref}")
        
    except Exception as e:
        print(f"Error recreating dataset: {e}")

if __name__ == "__main__":
    if not PROJECT_ID or not DATASET_ID:
        print("Error: GCP_PROJECT_ID or GCP_DATASET_ID not found in environment.")
    else:
        clear_bigquery()
