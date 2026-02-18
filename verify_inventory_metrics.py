import psycopg2
import os
from dotenv import load_dotenv

load_dotenv(".env")

def verify_inventory():
    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5434"),
        database=os.getenv("DB_NAME", "retail_db"),
        user=os.getenv("DB_USER", "retail_user"),
        password=os.getenv("DB_PASSWORD", "retail_password")
    )
    cur = conn.cursor()
    
    print("--- Inventory Metrics Check ---")
    cur.execute("SELECT COUNT(*) FROM inventory_metrics")
    count = cur.fetchone()[0]
    print(f"Total Rows in inventory_metrics: {count}")
    
    if count > 0:
        cur.execute("SELECT * FROM inventory_metrics LIMIT 5")
        rows = cur.fetchall()
        for row in rows:
            print(row)
    else:
        print("No metrics found yet. (Expected if Spark job hasn't run)")

    conn.close()

if __name__ == "__main__":
    verify_inventory()
