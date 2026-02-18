-- Window Function Queries for Retail Analytics
-- These queries are designed for BigQuery but follow standard SQL window function syntax.

-- 1. Product Performance: Revenue and Rank
-- Calculates total revenue per product, its rank, and its contribution to total revenue.
SELECT 
    p.name as product_name,
    p.category,
    SUM(f.amount) as product_revenue,
    RANK() OVER (PARTITION BY p.category ORDER BY SUM(f.amount) DESC) as rank_in_category,
    RANK() OVER (ORDER BY SUM(f.amount) DESC) as overall_rank,
    SUM(f.amount) / SUM(SUM(f.amount)) OVER () * 100 as pct_total_revenue
FROM `retail_wh.fact_sales` f
JOIN `retail_wh.dim_product` p ON f.product_ref_id = p.product_ref_id
GROUP BY 1, 2
ORDER BY product_revenue DESC;

-- 2. Store Performance: Daily Revenue and Running Total
-- Calculates daily revenue for each store and a running total (cumulative sum) over time.
SELECT 
    s.name as store_name,
    DATE(f.timestamp) as sale_date,
    SUM(f.amount) as daily_revenue,
    SUM(SUM(f.amount)) OVER (
        PARTITION BY s.name 
        ORDER BY DATE(f.timestamp) 
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) as cumulative_revenue_to_date
FROM `retail_wh.fact_sales` f
JOIN `retail_wh.dim_store` s ON f.store_ref_id = s.store_ref_id
GROUP BY 1, 2
ORDER BY store_name, sale_date;

-- 3. Top Products per Store (Ranked)
-- Finds the top 3 selling products for each store.
WITH StoreProductSales AS (
    SELECT 
        s.name as store_name,
        p.name as product_name,
        SUM(f.amount) as sales_amount
    FROM `retail_wh.fact_sales` f
    JOIN `retail_wh.dim_store` s ON f.store_ref_id = s.store_ref_id
    JOIN `retail_wh.dim_product` p ON f.product_ref_id = p.product_ref_id
    GROUP BY 1, 2
),
RankedSales AS (
    SELECT 
        *,
        RANK() OVER (PARTITION BY store_name ORDER BY sales_amount DESC) as rank
    FROM StoreProductSales
)
SELECT * FROM RankedSales WHERE rank <= 3;
