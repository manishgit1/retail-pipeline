-- Create the retail_db if it doesn't exist (handled by postgres container init mostly, but good to be explicit for tables)
CREATE USER retail_user WITH PASSWORD 'retail_password';
CREATE DATABASE retail_db;
GRANT ALL PRIVILEGES ON DATABASE retail_db TO retail_user;

\c retail_db

-- Dimensions

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id BIGSERIAL PRIMARY KEY,
    customer_ref_id CHAR(32) UNIQUE NOT NULL, -- UUID Hex
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
ALTER TABLE dim_customer OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS dim_product (
    product_id BIGSERIAL PRIMARY KEY,
    product_ref_id CHAR(32) UNIQUE NOT NULL, -- UUID Hex
    name VARCHAR(255),
    category VARCHAR(100),
    unit_price DECIMAL(10, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
ALTER TABLE dim_product OWNER TO retail_user;

-- Merged Store and Vendor as "Store" for this context
CREATE TABLE IF NOT EXISTS dim_store (
    store_id BIGSERIAL PRIMARY KEY,
    store_ref_id CHAR(32) UNIQUE NOT NULL, -- UUID Hex
    name VARCHAR(255),
    city VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
ALTER TABLE dim_store OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS dim_time (
    time_id VARCHAR(32) PRIMARY KEY, -- MD5 of timestamp string, keeping as is for time dim
    timestamp TIMESTAMP,
    year INT,
    month INT,
    day INT,
    hour INT,
    day_of_week VARCHAR(20)
);
ALTER TABLE dim_time OWNER TO retail_user;

-- Facts
CREATE TABLE IF NOT EXISTS fact_sales (
    transaction_id BIGSERIAL PRIMARY KEY,
    transaction_ref_id CHAR(32) UNIQUE NOT NULL, -- UUID Hex
    customer_id BIGINT REFERENCES dim_customer(customer_id),
    product_id BIGINT REFERENCES dim_product(product_id),
    store_id BIGINT REFERENCES dim_store(store_id),
    time_id VARCHAR(32) REFERENCES dim_time(time_id),
    quantity INT,
    amount DECIMAL(10, 2),
    discount DECIMAL(10, 2),
    ingestion_timestamp TIMESTAMP,
    timestamp TIMESTAMP
);
ALTER TABLE fact_sales OWNER TO retail_user;

-- Data Quality Errors
CREATE TABLE IF NOT EXISTS dq_errors (
    error_id SERIAL PRIMARY KEY,
    transaction_ref_id VARCHAR(100),
    original_payload TEXT,
    error_reason TEXT,
    ingestion_timestamp TIMESTAMP
);
ALTER TABLE dq_errors OWNER TO retail_user;

-- Staging Tables (for Upsert)
CREATE TABLE IF NOT EXISTS stg_dim_customer (LIKE dim_customer INCLUDING ALL);
ALTER TABLE stg_dim_customer OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS stg_dim_product (LIKE dim_product INCLUDING ALL);
ALTER TABLE stg_dim_product OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS stg_dim_store (LIKE dim_store INCLUDING ALL);
ALTER TABLE stg_dim_store OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS stg_dim_time (LIKE dim_time INCLUDING ALL);
ALTER TABLE stg_dim_time OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS stg_fact_sales (LIKE fact_sales INCLUDING ALL);
ALTER TABLE stg_fact_sales OWNER TO retail_user;

-- Views for Dashboard

-- 1. Top Products by Revenue
CREATE OR REPLACE VIEW view_top_products AS
SELECT 
    p.name as product_name,
    p.category,
    SUM(fs.amount) as total_revenue,
    SUM(fs.quantity) as total_quantity
FROM fact_sales fs
JOIN dim_product p ON fs.product_id = p.product_id
GROUP BY p.name, p.category
ORDER BY total_revenue DESC;
ALTER VIEW view_top_products OWNER TO retail_user;

-- 2. Best Performing Stores
CREATE OR REPLACE VIEW view_top_stores AS
SELECT 
    s.name as store_name,
    s.city,
    SUM(fs.amount) as total_revenue,
    COUNT(fs.transaction_id) as transaction_count
FROM fact_sales fs
JOIN dim_store s ON fs.store_id = s.store_id
GROUP BY s.name, s.city
ORDER BY total_revenue DESC;
ALTER VIEW view_top_stores OWNER TO retail_user;

-- 3. Revenue Trends (Daily)
CREATE OR REPLACE VIEW view_daily_revenue AS
SELECT 
    t.year,
    t.month,
    t.day,
    SUM(fs.amount) as total_revenue
FROM fact_sales fs
JOIN dim_time t ON fs.time_id = t.time_id
GROUP BY t.year, t.month, t.day
ORDER BY t.year DESC, t.month DESC, t.day DESC;
ALTER VIEW view_daily_revenue OWNER TO retail_user;

-- 4. Peak Sales Hours
CREATE OR REPLACE VIEW view_peak_hours AS
SELECT 
    t.hour,
    SUM(fs.amount) as total_revenue,
    COUNT(fs.transaction_id) as transaction_count
FROM fact_sales fs
JOIN dim_time t ON fs.time_id = t.time_id
GROUP BY t.hour
ORDER BY total_revenue DESC;
ALTER VIEW view_peak_hours OWNER TO retail_user;

-- 5. Recent Sales for Real-time Chart
CREATE OR REPLACE VIEW view_recent_sales AS
SELECT 
    fs.timestamp,
    p.category,
    fs.amount
FROM fact_sales fs
JOIN dim_product p ON fs.product_id = p.product_id
ORDER BY fs.timestamp DESC
LIMIT 1000;
ALTER VIEW view_recent_sales OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS pipeline_audit (
    execution_id SERIAL PRIMARY KEY,
    dag_id VARCHAR(100),
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status VARCHAR(50),
    rows_processed INT,
    message TEXT
);
ALTER TABLE pipeline_audit OWNER TO retail_user;
