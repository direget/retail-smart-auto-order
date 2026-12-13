CREATE DATABASE IF NOT EXISTS retail_dwh ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS retail_dwh.auto_order_plan
(
    `calculation_date` Date,
    `target_order_date` Date,
    `store_id` String,
    `product_id` String,
    `product_name` String,
    `category` String,
    `supplier_type` String,
    `avg_daily_sales` Float64,
    `predicted_demand` UInt32,
    `ending_stock` UInt32,
    `box_qty` UInt32,
    `recommended_units` UInt32,
    `recommended_boxes` UInt32,
    `is_out_of_stock` UInt8
)
ENGINE = MergeTree
ORDER BY (calculation_date, store_id, product_id)
SETTINGS index_granularity = 8192
;

CREATE TABLE IF NOT EXISTS retail_dwh.dq_metrics
(
    `process_date` Date,
    `total_rows` UInt32,
    `valid_rows` UInt32,
    `quarantine_rows` UInt32,
    `error_rate_pct` Float64
)
ENGINE = MergeTree
ORDER BY process_date
SETTINGS index_granularity = 8192
;

CREATE TABLE IF NOT EXISTS retail_dwh.sales_fact
(
    `sale_date` Date,
    `receipt_id` String,
    `sale_timestamp` DateTime,
    `store_id` String,
    `product_id` String,
    `product_name` String,
    `category` String,
    `quantity` UInt32,
    `price` Float64,
    `revenue` Float64,
    `is_promo` UInt8
)
ENGINE = MergeTree
ORDER BY (sale_date, store_id, product_id)
SETTINGS index_granularity = 8192
;

