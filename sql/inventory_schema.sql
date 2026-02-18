-- Inventory Analytics Schema

-- 1. Fact Inventory Snapshot (Daily Snapshot of Stock)
CREATE TABLE IF NOT EXISTS fact_inventory_snapshot (
    snapshot_id BIGSERIAL PRIMARY KEY,
    snapshot_date DATE NOT NULL,
    product_ref_id CHAR(32) NOT NULL, -- UUID Hex
    store_ref_id CHAR(32) NOT NULL, -- UUID Hex
    quantity_on_hand INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(snapshot_date, product_ref_id, store_ref_id)
);
ALTER TABLE fact_inventory_snapshot OWNER TO retail_user;

-- 2. Inventory Metrics (Aggregated Daily Metrics)
CREATE TABLE IF NOT EXISTS inventory_metrics (
    metric_id BIGSERIAL PRIMARY KEY,
    date DATE NOT NULL,
    product_ref_id CHAR(32) NOT NULL,
    store_ref_id CHAR(32) NOT NULL,
    daily_sales_quantity INT DEFAULT 0,
    stock_at_hand_quantity INT DEFAULT 0,
    sell_through_rate DECIMAL(10, 4), -- Sales / (Sales + Stock)
    turnover_ratio DECIMAL(10, 4), -- Sales / Avg Stock (simplified for daily)
    classification VARCHAR(50), -- 'Fast-Moving', 'Slow-Moving', 'Normal'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date, product_ref_id, store_ref_id)
);
ALTER TABLE inventory_metrics OWNER TO retail_user;

-- Staging tables for Upserts if needed by Spark
CREATE TABLE IF NOT EXISTS stg_inventory_metrics (LIKE inventory_metrics INCLUDING ALL);
ALTER TABLE stg_inventory_metrics OWNER TO retail_user;
