import streamlit as st
import pandas as pd
import psycopg2
import time
import plotly.express as px
from datetime import datetime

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
    page_title="Real-Time Retail Dashboard",
    page_icon="🛒",
    layout="wide"
)

st.title("🛒 Real-Time Retail Sales Dashboard")
st.markdown("Monitor transaction data flowing through Kafka -> Spark -> Postgres")

# Auto-refresh
placeholder = st.empty()

while True:
    try:
        conn = get_db_connection()
        
        # Query 1: Total Sales by Category (Aggregated View)
        query_agg = """
            SELECT category, SUM(total_sales) as sales, SUM(transaction_count) as transactions 
            FROM sales_dashboard 
            GROUP BY category
            ORDER BY sales DESC
        """
        df_agg = pd.read_sql(query_agg, conn)
        
        # Query 2: Recent Trend (Time Series)
        query_trend = """
            SELECT window_start, category, total_sales 
            FROM sales_dashboard 
            WHERE window_start >= NOW() - INTERVAL '1 hour'
            ORDER BY window_start ASC
        """
        df_trend = pd.read_sql(query_trend, conn)
        
        conn.close()
        
        with placeholder.container():
            # Metrics Row
            total_revenue = df_agg['sales'].sum()
            total_txns = df_agg['transactions'].sum()
            
            kpi1, kpi2, kpi3 = st.columns(3)
            kpi1.metric(
                label="Total Revenue",
                value=f"${total_revenue:,.2f}",
                delta=f"+{df_trend['total_sales'].sum():,.2f} (Last Hour)" if not df_trend.empty else "0"
            )
            kpi2.metric(
                label="Total Transactions",
                value=f"{total_txns:,}"
            )
            kpi3.metric(
                label="Active Categories",
                value=len(df_agg)
            )
            
            # Charts Row
            c1, c2 = st.columns(2)
            
            with c1:
                st.subheader("Sales by Category")
                fig_bar = px.bar(
                    df_agg, x='category', y='sales', 
                    color='category', 
                    text_auto='.2s',
                    title="Total Sales by Category"
                )
                st.plotly_chart(fig_bar, use_container_width=True, key=f"bar_{time.time()}")
                
            with c2:
                st.subheader("Sales Trend (Last Hour)")
                if not df_trend.empty:
                    fig_line = px.line(
                        df_trend, x='window_start', y='total_sales', 
                        color='category',
                        title="Sales Over Time"
                    )
                    st.plotly_chart(fig_line, use_container_width=True, key=f"line_{time.time()}")
                else:
                    st.info("Waiting for trend data...")

            st.dataframe(df_agg, use_container_width=True)
            
            st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            
        time.sleep(2) # Refresh every 2 seconds
        
    except Exception as e:
        st.error(f"Error connecting to database: {e}")
        time.sleep(5)
