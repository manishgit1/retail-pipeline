-- Create the retail_db if it doesn't exist (handled by postgres container init mostly, but good to be explicit for tables)
CREATE USER retail_user WITH PASSWORD 'retail_password';
CREATE DATABASE retail_db;
GRANT ALL PRIVILEGES ON DATABASE retail_db TO retail_user;

\c retail_db

CREATE OR REPLACE VIEW sales_dashboard AS
SELECT 
    fs.timestamp as window_start,
    fs.timestamp as window_end,
    dp.category_name as category,
    fs.amount as total_sales,
    1 as transaction_count,
    fs.ingestion_timestamp as updated_at
FROM fact_sales fs
JOIN dim_product dp ON fs.category_id = dp.category_id;

ALTER TABLE sales_dashboard OWNER TO retail_user;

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

-- Dimensions
CREATE TABLE IF NOT EXISTS dim_customer (
    user_id VARCHAR(32) PRIMARY KEY,
    first_name VARCHAR(100),
    last_name VARCHAR(100)
);
ALTER TABLE dim_customer OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS dim_product (
    category_id VARCHAR(32) PRIMARY KEY,
    category_name VARCHAR(100)
);
ALTER TABLE dim_product OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS dim_time (
    time_id VARCHAR(32) PRIMARY KEY,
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
    transaction_id VARCHAR(100) PRIMARY KEY,
    user_id VARCHAR(32),
    category_id VARCHAR(32),
    time_id VARCHAR(32),
    amount DECIMAL(10, 2),
    ingestion_timestamp TIMESTAMP,
    timestamp TIMESTAMP
);
ALTER TABLE fact_sales OWNER TO retail_user;

-- Data Quality Errors
CREATE TABLE IF NOT EXISTS dq_errors (
    error_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(100),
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

CREATE TABLE IF NOT EXISTS stg_dim_time (LIKE dim_time INCLUDING ALL);
ALTER TABLE stg_dim_time OWNER TO retail_user;

CREATE TABLE IF NOT EXISTS stg_fact_sales (LIKE fact_sales INCLUDING ALL);
ALTER TABLE stg_fact_sales OWNER TO retail_user;
