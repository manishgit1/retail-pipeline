from datetime import datetime, timedelta
import random
import psycopg2
import os
from dotenv import load_dotenv

# Load Env
load_dotenv(".env")

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5434")
DB_NAME = os.getenv("DB_NAME", "retail_db")
DB_USER = os.getenv("DB_USER", "retail_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "retail_password")

def get_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )

def generate_inventory_data():
    conn = get_connection()
    cursor = conn.cursor()
    
    print("Fetching products and stores...")
    cursor.execute("SELECT product_ref_id FROM dim_product")
    products = [row[0] for row in cursor.fetchall()]
    
    cursor.execute("SELECT store_ref_id FROM dim_store")
    stores = [row[0] for row in cursor.fetchall()]
    
    print(f"Found {len(products)} products and {len(stores)} stores.")
    
    if not products or not stores:
        print("Error: Ensure dim_product and dim_store are populated first.")
        return

    # Generate snapshot for Today
    today = datetime.now().date()
    
    records = []
    print(f"Generating inventory snapshot for {today}...")
    
    for store_id in stores:
        for product_id in products:
            # Random quantity between 0 (stockout) and 100 (overstock potential)
            # Weighted towards normal stock (10-50)
            rand_val = random.random()
            if rand_val < 0.1:
                qty = 0 # 10% chance of stockout
            elif rand_val > 0.9:
                qty = random.randint(80, 200) # 10% chance of overstock
            else:
                qty = random.randint(5, 60) # Normal range
            
            records.append((today, product_id, store_id, qty))
    
    print(f"Inserting {len(records)} records into fact_inventory_snapshot...")
    
    insert_query = """
        INSERT INTO fact_inventory_snapshot (snapshot_date, product_ref_id, store_ref_id, quantity_on_hand)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (snapshot_date, product_ref_id, store_ref_id) 
        DO UPDATE SET quantity_on_hand = EXCLUDED.quantity_on_hand;
    """
    
    try:
        cursor.executemany(insert_query, records)
        conn.commit()
        print("Successfully populated inventory data.")
    except Exception as e:
        print(f"Error inserting data: {e}")
        conn.rollback()
    finally:
        cursor.close()
        conn.close()

if __name__ == "__main__":
    generate_inventory_data()
