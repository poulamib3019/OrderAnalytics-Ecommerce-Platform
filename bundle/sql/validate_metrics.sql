-- Validate the metric view by running a simple aggregation
-- This ensures the view is accessible and properly configured after gold layer updates

SELECT 
  'Metric View Validation' as check_name,
  COUNT(*) as record_count,
  CURRENT_TIMESTAMP() as validated_at
FROM (
  SELECT 
    region,
    order_month,
    MEASURE(order_count) as order_count,
    MEASURE(total_revenue) as total_revenue,
    MEASURE(active_order_count) as active_order_count
  FROM order_catalog.gold.order_metrics
  WHERE order_date >= DATE_SUB(CURRENT_DATE(), 180)  -- Last 6 months
  GROUP BY ALL
  LIMIT 10
) validation_sample;
