-- Check if metric view returns data for all regions
-- Validates regional coverage after semantic view refresh

SELECT 
  'Regional Coverage Check' as check_name,
  COUNT(DISTINCT region) as regions_with_data,
  CURRENT_TIMESTAMP() as checked_at
FROM (
  SELECT 
    region,
    MEASURE(order_count) as order_count
  FROM order_catalog.gold.order_metrics
  WHERE order_date >= DATE_SUB(CURRENT_DATE(), 30)  -- Last 30 days
  GROUP BY region
);
