import psycopg2
import pandas as pd
import os

def get_db_connection():
    return psycopg2.connect(
        host="localhost",
        port="5434",
        database="retail_db",
        user="retail_user",
        password="retail_password"
    )

def run_queries():
    conn = get_db_connection()
    try:
        print("--- Top 5 Products ---")
        df_prod = pd.read_sql("SELECT * FROM view_top_products LIMIT 5", conn)
        print(df_prod)

        print("\n--- Top 5 Stores ---")
        df_store = pd.read_sql("SELECT * FROM view_top_stores LIMIT 5", conn)
        print(df_store)

        print("\n--- Peak Hours ---")
        df_peak = pd.read_sql("SELECT * FROM view_peak_hours", conn)
        print(df_peak)

        print("\n--- Recent Sales Trend ---")
        df_trend = pd.read_sql("SELECT * FROM view_recent_sales LIMIT 5", conn)
        print(df_trend)

    except Exception as e:
        print(f"Error: {e}")
    finally:
        conn.close()

if __name__ == "__main__":
    run_queries()
