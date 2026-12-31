-- Run in the project database after loading Silver and creating the Gold views.
-- Read only. One source row is an order line, not an order.
-- 1. Reconcile after joins. The two rows should match across all measures.
SELECT 'Silver' AS layer, COUNT(*) AS line_count,
       COUNT(DISTINCT sls_ord_num) AS orders, SUM(sls_sales) AS sales,
       SUM(CASE WHEN sls_order_dt IS NULL THEN 1 ELSE 0 END) AS undated_lines
FROM silver.crm_sales_details
UNION ALL
SELECT 'Gold', COUNT(*), COUNT(DISTINCT order_number), SUM(sales_amount),
       SUM(CASE WHEN order_date IS NULL THEN 1 ELSE 0 END)
FROM gold.fact_sales;

-- 2. Do not assign sales to a year when the order date is unknown.
SELECT COUNT(*) AS excluded_lines, SUM(sales_amount) AS excluded_sales
FROM gold.fact_sales WHERE order_date IS NULL;

-- 3. Compare calendar years with all 12 months represented. This does not
-- guarantee every day is present. Report only the three years under review.
-- Exclude entire orders with missing or inconsistent dates so the average
-- never includes a partial basket. Section 2 counts undated lines only.
WITH baskets AS (
    SELECT order_number, MIN(order_date) AS order_date,
           SUM(CAST(sales_amount AS DECIMAL(18,2))) AS amount
    FROM gold.fact_sales
    GROUP BY order_number
    HAVING COUNT(order_date) = COUNT(*) AND MIN(order_date) = MAX(order_date)
), annual AS (
    SELECT YEAR(order_date) AS sales_year,
           COUNT(DISTINCT MONTH(order_date)) AS months_seen,
           COUNT(DISTINCT order_number) AS orders,
           SUM(amount) AS sales
    FROM baskets
    WHERE order_date >= '2011-01-01' AND order_date < '2014-01-01'
    GROUP BY YEAR(order_date)
), measures AS (
    SELECT sales_year, orders, sales, 1.0 * sales / NULLIF(orders,0) AS avg_order
    FROM annual WHERE months_seen = 12
)
SELECT a.sales_year, a.orders, a.sales, ROUND(a.avg_order,2) AS avg_order_value,
       ROUND(100.0 * (a.sales - b.sales) / NULLIF(b.sales,0),2) AS sales_change_pct,
       ROUND(100.0 * (a.orders - b.orders) / NULLIF(b.orders,0),2) AS order_change_pct,
       ROUND(100.0 * (a.avg_order - b.avg_order) / NULLIF(b.avg_order,0),2) AS avg_order_change_pct
FROM measures a
LEFT JOIN measures b ON b.sales_year = a.sales_year - 1
ORDER BY a.sales_year;

-- 4. Quantify the full set of excluded orders.
SELECT COUNT(*) AS excluded_orders, SUM(lines_in_order) AS lines_removed,
       SUM(amount) AS sales_removed
FROM (
    SELECT order_number, COUNT(*) AS lines_in_order, SUM(sales_amount) AS amount
    FROM gold.fact_sales
    GROUP BY order_number
    HAVING COUNT(order_date) < COUNT(*) OR MIN(order_date) <> MAX(order_date)
) AS rejected;
