-- =============================================================================
-- Order Analytics Metric View
-- =============================================================================
-- This metric view centralizes all order-related business metrics for the
-- Order Analytics E-commerce Platform. It supports KPI analysis including:
--   * Active Orders per Region (Last 6 Months)
--   * Order Volume Drop per Product Category
--   * Revenue analysis and customer segmentation
-- =============================================================================

CREATE OR REPLACE VIEW order_catalog.gold.order_metrics
WITH METRICS
LANGUAGE YAML
AS $$
  version: 1.1
  
  source: order_catalog.silver.order_fact
  
  comment: >
    Centralized metric view for order analytics. Provides standardized 
    definitions for order counts, revenue, active orders, and volume analysis
    across regions, product categories, and customer segments.
  
  dimensions:
    -- =========================================================================
    -- Date Dimensions
    -- =========================================================================
    - name: order_date
      expr: order_date
      display_name: Order Date
      comment: Date when the order was placed
      format:
        type: date
        date_format: year_month_day
      synonyms:
        - date
        - order day
        - purchase date
    
    - name: order_month
      expr: DATE_TRUNC('MONTH', order_date)
      display_name: Order Month
      comment: Month when the order was placed
      format:
        type: date
        date_format: locale_short_month
      synonyms:
        - month
        - order month
        - purchase month
    
    - name: order_year
      expr: YEAR(order_date)
      display_name: Order Year
      comment: Year when the order was placed
      synonyms:
        - year
        - order year
    
    - name: order_quarter
      expr: CONCAT('Q', QUARTER(order_date), ' ', YEAR(order_date))
      display_name: Order Quarter
      comment: Quarter when the order was placed
      synonyms:
        - quarter
        - fiscal quarter
    
    -- =========================================================================
    -- Geographic Dimensions
    -- =========================================================================
    - name: region
      expr: region
      display_name: Region
      comment: Geographic region for the order (NORTH, SOUTH, EAST, WEST)
      synonyms:
        - geographic region
        - location
        - area
    
    -- =========================================================================
    -- Product Dimensions
    -- =========================================================================
    - name: product_category
      expr: product_category
      display_name: Product Category
      comment: Product category (e.g., ELECTRONICS, CLOTHING, BOOKS)
      synonyms:
        - category
        - product type
        - product line
    
    - name: brand
      expr: brand
      display_name: Brand
      comment: Product brand
      synonyms:
        - product brand
        - manufacturer
    
    - name: product_name
      expr: product_name
      display_name: Product Name
      comment: Name of the product
      synonyms:
        - product
        - item name
    
    -- =========================================================================
    -- Customer Dimensions
    -- =========================================================================
    - name: customer_segment
      expr: customer_segment
      display_name: Customer Segment
      comment: Customer segmentation group
      synonyms:
        - segment
        - customer type
        - customer category
    
    - name: customer_city
      expr: customer_city
      display_name: Customer City
      comment: City where the customer is located
      synonyms:
        - city
        - customer location
    
    - name: customer_state
      expr: customer_state
      display_name: Customer State
      comment: State where the customer is located
      synonyms:
        - state
        - customer state
    
    - name: customer_country
      expr: customer_country
      display_name: Customer Country
      comment: Country where the customer is located
      synonyms:
        - country
        - customer country
    
    -- =========================================================================
    -- Order Status Dimensions
    -- =========================================================================
    - name: order_status
      expr: order_status
      display_name: Order Status
      comment: Current status of the order
      synonyms:
        - status
        - order state
    
    - name: is_active_order
      expr: |-
        CASE 
          WHEN is_active = true THEN 'Active'
          ELSE 'Inactive'
        END
      display_name: Active Status
      comment: Whether the order is active (PENDING, PROCESSING, SHIPPED) or not
      synonyms:
        - active
        - order activity
    
    -- =========================================================================
    -- Payment Dimensions
    -- =========================================================================
    - name: payment_method
      expr: payment_method
      display_name: Payment Method
      comment: Method used for payment
      synonyms:
        - payment type
        - payment option
    
    - name: payment_status
      expr: payment_status
      display_name: Payment Status
      comment: Status of the payment
      synonyms:
        - payment state
  
  measures:
    -- =========================================================================
    -- Core Order Metrics
    -- =========================================================================
    - name: order_count
      expr: COUNT(DISTINCT order_id)
      display_name: Total Orders
      comment: Total number of orders
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - orders
        - order volume
        - number of orders
        - order quantity
    
    - name: total_line_items
      expr: COUNT(*)
      display_name: Total Line Items
      comment: Total number of order line items (order-product combinations)
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - line items
        - items
    
    -- =========================================================================
    -- Active Order Metrics (KPI 1)
    -- =========================================================================
    - name: active_order_count
      expr: COUNT(DISTINCT CASE WHEN is_active = true THEN order_id END)
      display_name: Active Orders
      comment: Number of orders with active status (PENDING, PROCESSING, SHIPPED)
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - active orders
        - pending orders
        - in-flight orders
        - open orders
    
    - name: inactive_order_count
      expr: COUNT(DISTINCT CASE WHEN is_active = false THEN order_id END)
      display_name: Inactive Orders
      comment: Number of orders with inactive status (DELIVERED, CANCELLED)
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - inactive orders
        - completed orders
        - closed orders
    
    -- =========================================================================
    -- Revenue Metrics
    -- =========================================================================
    - name: total_revenue
      expr: SUM(total_amount)
      display_name: Total Revenue
      comment: Sum of all order amounts
      format:
        type: currency
        currency_code: USD
        decimal_places:
          type: exact
          places: 2
      synonyms:
        - revenue
        - sales
        - total sales
        - order value
    
    - name: active_order_revenue
      expr: SUM(CASE WHEN is_active = true THEN total_amount ELSE 0 END)
      display_name: Active Order Revenue
      comment: Total revenue from active orders
      format:
        type: currency
        currency_code: USD
        decimal_places:
          type: exact
          places: 2
      synonyms:
        - active revenue
        - pending revenue
        - in-flight revenue
    
    - name: average_order_value
      expr: SUM(total_amount) / COUNT(DISTINCT order_id)
      display_name: Average Order Value
      comment: Average revenue per order
      format:
        type: currency
        currency_code: USD
        decimal_places:
          type: exact
          places: 2
      synonyms:
        - aov
        - avg order value
        - average order
    
    -- =========================================================================
    -- Quantity Metrics
    -- =========================================================================
    - name: total_quantity
      expr: SUM(quantity)
      display_name: Total Quantity
      comment: Total quantity of products ordered
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - quantity
        - units sold
        - total units
    
    - name: average_quantity_per_order
      expr: SUM(quantity) / COUNT(DISTINCT order_id)
      display_name: Avg Quantity per Order
      comment: Average quantity of products per order
      format:
        type: number
        decimal_places:
          type: exact
          places: 2
      synonyms:
        - avg quantity
        - average items per order
    
    -- =========================================================================
    -- Customer Metrics
    -- =========================================================================
    - name: unique_customers
      expr: COUNT(DISTINCT customer_id)
      display_name: Unique Customers
      comment: Number of distinct customers
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - customers
        - customer count
        - distinct customers
    
    - name: average_revenue_per_customer
      expr: SUM(total_amount) / COUNT(DISTINCT customer_id)
      display_name: Avg Revenue per Customer
      comment: Average revenue per unique customer
      format:
        type: currency
        currency_code: USD
        decimal_places:
          type: exact
          places: 2
      synonyms:
        - arpc
        - revenue per customer
        - customer value
    
    -- =========================================================================
    -- Product Metrics
    -- =========================================================================
    - name: unique_products
      expr: COUNT(DISTINCT product_id)
      display_name: Unique Products
      comment: Number of distinct products ordered
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - products
        - product count
        - distinct products
    
    -- =========================================================================
    -- Status-Specific Metrics
    -- =========================================================================
    - name: pending_orders
      expr: COUNT(DISTINCT CASE WHEN order_status = 'PENDING' THEN order_id END)
      display_name: Pending Orders
      comment: Number of orders with PENDING status
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - orders pending
    
    - name: processing_orders
      expr: COUNT(DISTINCT CASE WHEN order_status = 'PROCESSING' THEN order_id END)
      display_name: Processing Orders
      comment: Number of orders with PROCESSING status
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - orders processing
    
    - name: shipped_orders
      expr: COUNT(DISTINCT CASE WHEN order_status = 'SHIPPED' THEN order_id END)
      display_name: Shipped Orders
      comment: Number of orders with SHIPPED status
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - orders shipped
    
    - name: delivered_orders
      expr: COUNT(DISTINCT CASE WHEN order_status = 'DELIVERED' THEN order_id END)
      display_name: Delivered Orders
      comment: Number of orders with DELIVERED status
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - orders delivered
        - completed orders
    
    - name: cancelled_orders
      expr: COUNT(DISTINCT CASE WHEN order_status = 'CANCELLED' THEN order_id END)
      display_name: Cancelled Orders
      comment: Number of orders with CANCELLED status
      format:
        type: number
        decimal_places:
          type: exact
          places: 0
      synonyms:
        - orders cancelled
        - canceled orders
$$
