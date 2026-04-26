-- =============================================================================
-- Example Queries for Order Analytics Semantic View
-- =============================================================================
-- This file contains example queries using the order_metrics semantic view
-- to demonstrate how to query metrics after the gold layer updates
-- =============================================================================

-- =============================================================================
-- QUERY 1: Active Orders per Region (Last 6 Months)
-- =============================================================================
-- KPI #1 from semantic model - shows active order counts and revenue by region

SELECT 
  region,
  MEASURE(active_order_count) as active_orders,
  MEASURE(active_order_revenue) as active_revenue,
  MEASURE(order_count) as total_orders,
  MEASURE(total_revenue) as total_revenue
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 180)  -- Last 6 months
GROUP BY region
ORDER BY active_revenue DESC;

-- =============================================================================
-- QUERY 2: Order Volume by Product Category (Current vs Previous Period)
-- =============================================================================
-- KPI #2 from semantic model - compares recent 3 months vs previous 3 months

WITH current_period AS (
  SELECT 
    product_category,
    MEASURE(order_count) as current_order_count,
    MEASURE(total_revenue) as current_revenue
  FROM order_catalog.gold.order_metrics
  WHERE order_date >= DATE_SUB(CURRENT_DATE(), 90)  -- Last 3 months
  GROUP BY product_category
),
previous_period AS (
  SELECT 
    product_category,
    MEASURE(order_count) as previous_order_count,
    MEASURE(total_revenue) as previous_revenue
  FROM order_catalog.gold.order_metrics
  WHERE order_date >= DATE_SUB(CURRENT_DATE(), 180)
    AND order_date < DATE_SUB(CURRENT_DATE(), 90)  -- 3-6 months ago
  GROUP BY product_category
)
SELECT 
  c.product_category,
  c.current_order_count,
  p.previous_order_count,
  ROUND(((c.current_order_count - p.previous_order_count) / p.previous_order_count * 100), 2) as order_count_change_pct,
  c.current_revenue,
  p.previous_revenue,
  ROUND(((c.current_revenue - p.previous_revenue) / p.previous_revenue * 100), 2) as revenue_change_pct
FROM current_period c
INNER JOIN previous_period p ON c.product_category = p.product_category
ORDER BY order_count_change_pct ASC;

-- =============================================================================
-- QUERY 3: Monthly Order Trends with Moving Averages
-- =============================================================================

SELECT 
  order_month,
  MEASURE(order_count) as monthly_orders,
  MEASURE(total_revenue) as monthly_revenue,
  MEASURE(average_order_value) as avg_order_value,
  MEASURE(unique_customers) as unique_customers
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 365)  -- Last 12 months
GROUP BY order_month
ORDER BY order_month DESC;

-- =============================================================================
-- QUERY 4: Customer Segmentation Analysis
-- =============================================================================

SELECT 
  customer_segment,
  MEASURE(unique_customers) as customer_count,
  MEASURE(order_count) as total_orders,
  MEASURE(total_revenue) as total_revenue,
  MEASURE(average_revenue_per_customer) as avg_revenue_per_customer,
  MEASURE(average_order_value) as avg_order_value
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 90)  -- Last 3 months
GROUP BY customer_segment
ORDER BY total_revenue DESC;

-- =============================================================================
-- QUERY 5: Order Status Distribution
-- =============================================================================

SELECT 
  order_status,
  MEASURE(order_count) as order_count,
  MEASURE(total_revenue) as revenue,
  ROUND(MEASURE(order_count) * 100.0 / SUM(MEASURE(order_count)) OVER(), 2) as pct_of_total
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 30)  -- Last 30 days
GROUP BY order_status
ORDER BY order_count DESC;

-- =============================================================================
-- QUERY 6: Regional Performance Comparison
-- =============================================================================

SELECT 
  region,
  order_quarter,
  MEASURE(order_count) as orders,
  MEASURE(total_revenue) as revenue,
  MEASURE(unique_customers) as customers,
  MEASURE(average_order_value) as avg_order_value
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 365)  -- Last 12 months
GROUP BY region, order_quarter
ORDER BY region, order_quarter DESC;

-- =============================================================================
-- QUERY 7: Top Products by Revenue
-- =============================================================================

SELECT 
  product_category,
  brand,
  MEASURE(order_count) as order_count,
  MEASURE(total_revenue) as revenue,
  MEASURE(total_quantity) as units_sold,
  MEASURE(average_order_value) as avg_order_value
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 90)  -- Last 3 months
GROUP BY product_category, brand
ORDER BY revenue DESC
LIMIT 20;

-- =============================================================================
-- QUERY 8: Active vs Completed Orders Analysis
-- =============================================================================

SELECT 
  region,
  MEASURE(active_order_count) as active_orders,
  MEASURE(inactive_order_count) as completed_orders,
  MEASURE(active_order_revenue) as active_revenue,
  ROUND(MEASURE(active_order_count) * 100.0 / 
        (MEASURE(active_order_count) + MEASURE(inactive_order_count)), 2) as active_order_pct
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 30)  -- Last 30 days
GROUP BY region
ORDER BY active_revenue DESC;

-- =============================================================================
-- QUERY 9: Daily Order Volume Trend
-- =============================================================================

SELECT 
  order_date,
  MEASURE(order_count) as daily_orders,
  MEASURE(total_revenue) as daily_revenue,
  MEASURE(unique_customers) as unique_customers,
  MEASURE(average_order_value) as avg_order_value
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 30)  -- Last 30 days
GROUP BY order_date
ORDER BY order_date DESC;

-- =============================================================================
-- QUERY 10: Payment Method Analysis
-- =============================================================================

SELECT 
  payment_method,
  MEASURE(order_count) as order_count,
  MEASURE(total_revenue) as revenue,
  MEASURE(average_order_value) as avg_order_value,
  ROUND(MEASURE(order_count) * 100.0 / SUM(MEASURE(order_count)) OVER(), 2) as pct_of_orders
FROM order_catalog.gold.order_metrics
WHERE order_date >= DATE_SUB(CURRENT_DATE(), 90)  -- Last 3 months
GROUP BY payment_method
ORDER BY order_count DESC;
