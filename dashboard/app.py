import streamlit as st
import pandas as pd
from google.cloud import bigquery
import time
import plotly.express as px
from datetime import datetime
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configuration from Env
PROJECT_ID = os.getenv("GCP_PROJECT_ID", "project-78ea2dea-b09c-43ce-84b")
DATASET_ID = os.getenv("GCP_DATASET_ID", "retail_wh")

from google.oauth2 import service_account
import json

# BigQuery Connection
def get_bq_client():
    # 1. Try Authentication via Streamlit Secrets (Best for Cloud)
    if "gcp_service_account" in st.secrets:
        try:
            # st.secrets returns a native dict for the nested JSON key
            service_account_info = st.secrets["gcp_service_account"]
            credentials = service_account.Credentials.from_service_account_info(service_account_info)
            return bigquery.Client(credentials=credentials, project=PROJECT_ID)
        except Exception as e:
            st.error(f"Failed to load credentials from Streamlit secrets: {e}")
    
    # 2. Try Standard Environment Variable (Local/Docker)
    if "GOOGLE_APPLICATION_CREDENTIALS" not in os.environ:
        # Try to find it in current directory
        local_key_path = os.path.join(os.getcwd(), "gcp_key.json")
        if os.path.exists(local_key_path):
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = local_key_path
    
    # If Env var is set, Client() will pick it up automatically
    return bigquery.Client(project=PROJECT_ID)

st.set_page_config(
    page_title="Strategic Retail Analytics",
    page_icon="📈",
    layout="wide"
)

st.title("📈 Strategic Retail Analytics Dashboard (BigQuery)")
st.markdown("Real-time insights for executive decision making.")

# Auto-refresh
placeholder = st.empty()

while True:
    try:
        client = get_bq_client()
        
        # 1. KPI Metrics
        # Total Revenue Trend (Today)
        # Assuming timestamp is in UTC in BQ, we verify vs Current Date
        query_daily = f"""
            SELECT SUM(amount) as total_revenue 
            FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales` 
            WHERE DATE(timestamp) = CURRENT_DATE()
        """
        df_daily = client.query(query_daily).to_dataframe()
        # Handle None or NaN
        total_revenue_val = df_daily['total_revenue'].iloc[0] if not df_daily.empty else 0.0
        if pd.isna(total_revenue_val):
            total_revenue_today = 0.0
        else:
            total_revenue_today = total_revenue_val
        
        # 2. Top Products
        query_products = f"""
            SELECT p.name as product_name, SUM(f.amount) as total_revenue, SUM(f.quantity) as total_quantity
            FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales` f
            JOIN `{PROJECT_ID}.{DATASET_ID}.dim_product` p ON f.product_ref_id = p.product_ref_id
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 5
        """
        df_products = client.query(query_products).to_dataframe()
        
        # 3. Best Stores
        query_stores = f"""
            SELECT s.name as store_name, SUM(f.amount) as total_revenue, COUNT(f.transaction_ref_id) as transaction_count
            FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales` f
            JOIN `{PROJECT_ID}.{DATASET_ID}.dim_store` s ON f.store_ref_id = s.store_ref_id
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 5
        """
        df_stores = client.query(query_stores).to_dataframe()
        
        # 4. Peak Hours
        query_peak = f"""
            SELECT EXTRACT(HOUR FROM timestamp) as hour, SUM(amount) as total_revenue, COUNT(transaction_ref_id) as transaction_count
            FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales`
            GROUP BY 1
            ORDER BY 2 DESC
        """
        df_peak = client.query(query_peak).to_dataframe()
        
        # 5. Recent Sales for Trend Line
        query_recent = f"""
            SELECT f.timestamp, p.category, f.amount
            FROM `{PROJECT_ID}.{DATASET_ID}.fact_sales` f
            JOIN `{PROJECT_ID}.{DATASET_ID}.dim_product` p ON f.product_ref_id = p.product_ref_id
            ORDER BY f.timestamp DESC
            LIMIT 100
        """
        df_recent = client.query(query_recent).to_dataframe()
        
        
        with placeholder.container():
            # Metrics Row
            kpi1, kpi2, kpi3 = st.columns(3)
            kpi1.metric(
                label="Total Revenue (Today)",
                value=f"${total_revenue_today:,.2f}"
            )
            kpi2.metric(
                label="Top Product",
                value=df_products.iloc[0]['product_name'] if not df_products.empty else "N/A"
            )
            kpi3.metric(
                label="Top Store",
                value=df_stores.iloc[0]['store_name'] if not df_stores.empty else "N/A"
            )
            
            # Row 1: Products & Stores
            c1, c2 = st.columns(2)
            
            with c1:
                st.subheader("🏆 Top 5 Selling Products")
                if not df_products.empty:
                    fig_prod = px.bar(
                        df_products, x='total_revenue', y='product_name', 
                        orientation='h',
                        color='total_revenue',
                        text_auto='$.2s',
                        title="Revenue by Product"
                    )
                    fig_prod.update_layout(yaxis={'categoryorder':'total ascending'})
                    st.plotly_chart(fig_prod, use_container_width=True, key=f"prod_{time.time()}")
                else:
                    st.info("No data available")
                
            with c2:
                st.subheader("🏪 Best Performing Stores")
                if not df_stores.empty:
                    fig_store = px.bar(
                        df_stores, x='store_name', y='total_revenue',
                        color='total_revenue',
                        text_auto='$.2s',
                        title="Revenue by Store"
                    )
                    st.plotly_chart(fig_store, use_container_width=True, key=f"store_{time.time()}")
                else:
                    st.info("No data available")

            # Row 2: Trends & Peak Times
            c3, c4 = st.columns(2)
            
            with c3:
                st.subheader("⏰ Peak Sales Hours")
                if not df_peak.empty:
                    fig_peak = px.bar(
                        df_peak, x='hour', y='total_revenue',
                        title="Revenue by Hour of Day"
                    )
                    st.plotly_chart(fig_peak, use_container_width=True, key=f"peak_{time.time()}")
                else:
                    st.info("No data available")
            
            with c4:
                st.subheader("📉 Real-Time Sales Trend")
                if not df_recent.empty:
                    fig_trend = px.line(
                        df_recent, x='timestamp', y='amount', 
                        color='category',
                        title="Latest Transactions"
                    )
                    st.plotly_chart(fig_trend, use_container_width=True, key=f"trend_{time.time()}")
                else:
                    st.info("No data available")
            
            st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} (Source: BigQuery)")
            
        time.sleep(5) # Refresh every 5 seconds
        
    except Exception as e:
        placeholder.error(f"Error connecting to BigQuery: {e}")
        time.sleep(5)
