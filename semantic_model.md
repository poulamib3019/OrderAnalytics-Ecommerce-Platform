# Semantic Model for Order Analytics KPIs

## Overview
This document describes the semantic model for Order Analytics KPIs implemented in the Gold layer of the Medallion architecture. The semantic model provides business-friendly definitions and interpretations of key performance indicators.

---

## KPI 1: Active Orders per Region (Last 6 Months)

### Business Definition
**Active Orders per Region** measures the number of orders that are currently in an active state (pending, processing, or shipped) across different geographic regions over the last 6 months.

### Technical Definition
- **Data Source**: Silver layer (`silver.order_status_cleaned`)
- **Time Window**: Last 6 months (180 days) from current date
- **Active Order Status**: Orders with status `PENDING`, `PROCESSING`, or `SHIPPED`
- **Granularity**: Region level
- **Output Location**: `gold.active_orders_per_region`

### Calculation Logic
1. Filter orders where `order_date >= (current_date - 180 days)`
2. Filter orders where `is_active = True` (status in [PENDING, PROCESSING, SHIPPED])
3. Group by `region`
4. Aggregate:
   - Count of active orders (`active_orders_count`)
   - Sum of total order amounts (`total_active_order_value`)

### Output Schema
| Column Name | Data Type | Description |
|------------|-----------|-------------|
| `kpi_date` | DATE | Date when KPI was calculated |
| `region` | STRING | Geographic region (e.g., NORTH, SOUTH, EAST, WEST) |
| `active_orders_count` | BIGINT | Number of active orders in the region |
| `total_active_order_value` | DOUBLE | Total monetary value of active orders |
| `lookback_period_days` | INT | Number of days in lookback period (180) |

### Business Interpretation
- **Higher values** indicate regions with more pending/processing orders, which may suggest:
  - High demand or sales volume
  - Potential fulfillment bottlenecks
  - Regional growth opportunities
  
- **Lower values** may indicate:
  - Efficient order fulfillment
  - Lower regional demand
  - Need for regional marketing/investment

### Use Cases
- Regional operational planning
- Inventory allocation decisions
- Capacity planning for fulfillment centers
- Regional performance benchmarking

---

## KPI 2: Order Volume Drop per Product Category

### Business Definition
**Order Volume Drop per Product Category** analyzes the percentage change in order volume (count and quantity) for each product category by comparing the current period (last 3 months) with the previous period (3-6 months ago).

### Technical Definition
- **Data Source**: Silver layer (`silver.order_status_cleaned`)
- **Current Period**: Last 3 months (90 days) from current date
- **Previous Period**: 3-6 months ago (days 90-180 from current date)
- **Granularity**: Product category level
- **Output Location**: `gold.order_volume_drop_per_category`

### Calculation Logic
1. Filter orders where `order_date >= (current_date - 180 days)` and `order_date < current_date`
2. Split into two periods:
   - **Current Period**: `order_date >= (current_date - 90 days)`
   - **Previous Period**: `(current_date - 180 days) <= order_date < (current_date - 90 days)`
3. For each period, group by `product_category` and aggregate:
   - Count of orders (`order_count`)
   - Sum of quantities (`total_quantity`)
4. Calculate drop percentages:
   - `order_count_drop = ((current_order_count - previous_order_count) / previous_order_count) * 100`
   - `quantity_drop_percentage = ((current_total_quantity - previous_total_quantity) / previous_total_quantity) * 100`

### Output Schema
| Column Name | Data Type | Description |
|------------|-----------|-------------|
| `kpi_date` | DATE | Date when KPI was calculated |
| `product_category` | STRING | Product category (e.g., ELECTRONICS, CLOTHING, BOOKS) |
| `current_order_count` | BIGINT | Number of orders in current period (last 3 months) |
| `previous_order_count` | BIGINT | Number of orders in previous period (3-6 months ago) |
| `order_count_drop` | DOUBLE | Percentage change in order count (negative = drop, positive = increase) |
| `current_total_quantity` | BIGINT | Total quantity ordered in current period |
| `previous_total_quantity` | BIGINT | Total quantity ordered in previous period |
| `quantity_drop_percentage` | DOUBLE | Percentage change in total quantity (negative = drop, positive = increase) |

### Business Interpretation
- **Negative drop percentages** indicate declining order volume:
  - Categories with significant drops (e.g., < -20%) may require:
    - Marketing campaigns
    - Pricing strategy review
    - Product quality improvements
    - Inventory reduction
    
- **Positive values** indicate increasing order volume:
  - Success stories to analyze
  - Categories to invest in
  - Opportunities for expansion
  
- **Near-zero values** indicate stable demand:
  - Mature product categories
  - Consistent market performance

### Use Cases
- Product category performance monitoring
- Marketing campaign effectiveness
- Inventory management decisions
- Product lifecycle management
- Strategic planning and forecasting

---

## Data Flow Summary

```
Bronze Layer (Raw)
    ↓
    Kafka Consumer → Delta Lake (order_status_raw)
    ↓
Silver Layer (Cleaned)
    ↓
    JSON Parsing + Data Cleaning → Delta Lake (order_status_cleaned)
    ↓
Gold Layer (Aggregated)
    ↓
    KPI Aggregations → Delta Lake (active_orders_per_region, order_volume_drop_per_category)
    ↓
Visualization Layer
    ↓
    Dashboards, Reports, Analytics
```

## Notes
- All dates are calculated relative to the processing date
- Active orders exclude `DELIVERED` and `CANCELLED` statuses
- Categories with no previous period data are treated as 0% change
- All monetary values are stored in the base currency unit
- Regions and categories are standardized to uppercase for consistency

