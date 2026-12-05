-- Order 1012 has a negative quantity in the example file.
SELECT order_id, quantity, failure_reason
FROM retail_dlt_catalog.sales_quality.quarantine_sales_bad_records
WHERE order_id = '1012';

-- Expected clean row count for order 1012: zero.
SELECT COUNT(*) AS clean_rows_for_1012
FROM retail_dlt_catalog.sales_quality.silver_sales_clean
WHERE order_id = '1012';

-- Each total is 3017.50 when the three sample files are loaded once.
SELECT 'category' AS summary_type, SUM(total_revenue) AS sales
FROM retail_dlt_catalog.sales_quality.gold_revenue_by_category
UNION ALL
SELECT 'day' AS summary_type, SUM(daily_revenue) AS sales
FROM retail_dlt_catalog.sales_quality.gold_daily_sales_summary;

-- Check invalid records captured by the quarantine table
SELECT *
FROM retail_dlt_catalog.sales_quality.quarantine_sales_bad_records;

-- Check Gold revenue summary by product category
SELECT *
FROM retail_dlt_catalog.sales_quality.gold_revenue_by_category;

-- Check Gold daily sales summary
SELECT *
FROM retail_dlt_catalog.sales_quality.gold_daily_sales_summary;

-- Check clean Silver records
SELECT *
FROM retail_dlt_catalog.sales_quality.silver_sales_clean;

-- Check raw Bronze records
SELECT *
FROM retail_dlt_catalog.sales_quality.bronze_sales_raw;
