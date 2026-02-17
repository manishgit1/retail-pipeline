import streamlit as st
import pandas as pd
import psycopg2
import time
import plotly.express as px
from datetime import datetime
import os

# Database Connection
def get_db_connection():
    conn = psycopg2.connect(
        host="localhost",
        port="5434", # External port mapped to 5432
        database="retail_db",
        user="retail_user",
        password="retail_password"
    )
    return conn

st.set_page_config(
    page_title="Strategic Retail Analytics",
    page_icon="📈",
    layout="wide"
)

st.title("📈 Strategic Retail Analytics Dashboard")
st.markdown("Real-time insights for executive decision making.")

# Auto-refresh
placeholder = st.empty()

while True:
    try:
        conn = get_db_connection()
        
        # 1. KPI Metrics
        # Total Revenue Trend (Today)
        df_daily = pd.read_sql("SELECT total_revenue FROM view_daily_revenue LIMIT 1", conn)
        total_revenue_today = df_daily['total_revenue'].iloc[0] if not df_daily.empty else 0.0
        
        # 2. Top Products
        df_products = pd.read_sql("SELECT * FROM view_top_products LIMIT 5", conn)
        
        # 3. Best Stores
        df_stores = pd.read_sql("SELECT * FROM view_top_stores LIMIT 5", conn)
        
        # 4. Peak Hours
        df_peak = pd.read_sql("SELECT * FROM view_peak_hours", conn)
        
        # 5. Recent Sales for Trend Line
        df_recent = pd.read_sql("SELECT * FROM view_recent_sales", conn)
        
        conn.close()
        
        with placeholder.container():
            # Metrics Row
            kpi1, kpi2, kpi3 = st.columns(3)
            kpi1.metric(
                label="Total Revenue (All Time)",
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
            
            st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            
        time.sleep(5) # Refresh every 5 seconds
        
    except Exception as e:
        st.error(f"Error connecting to database: {e}")
        time.sleep(5)
