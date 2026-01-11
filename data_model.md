# Data Model for Order Analytics Project

## Overview

This document describes the dimensional data model (star schema) for the Order Analytics project. The model follows the Medallion architecture with dimension and fact tables in the Silver layer, and aggregated KPIs in the Gold layer.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    BRONZE LAYER (Raw Data)                  │
├─────────────────────────────────────────────────────────────┤
│ • bronze.orders_raw      (Order events from Kafka)         │
│ • bronze.customers_raw   (Customer data from Kafka)        │
│ • bronze.products_raw    (Product data from Kafka)         │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│              SILVER LAYER (Dimensional Model)               │
├─────────────────────────────────────────────────────────────┤
│                    DIMENSION TABLES                         │
│ • silver.customer_dim    (Customer dimension)               │
│ • silver.product_dim     (Product dimension)                │
│                                                             │
│                     FACT TABLES                             │
│ • silver.order_fact      (Order fact with dimensional keys) │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│              GOLD LAYER (Aggregated KPIs)                   │
├─────────────────────────────────────────────────────────────┤
│ • gold.active_orders_per_region                             │
│ • gold.order_volume_drop_per_category                       │
└─────────────────────────────────────────────────────────────┘
```

---

## Entity-Relationship (ER) Diagram

### ER Diagram with Primary Keys and Foreign Keys

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        DIMENSIONAL MODEL (Star Schema)                       │
└─────────────────────────────────────────────────────────────────────────────┘

                    ┌──────────────────────────────────┐
                    │   silver.customer_dim            │
                    │   (Dimension Table)              │
                    ├──────────────────────────────────┤
                    │ PK: customer_id                  │
                    │──────────────────────────────────│
                    │ customer_id (PK)                 │
                    │ customer_name                    │
                    │ email                            │
                    │ phone                            │
                    │ address                          │
                    │ city                             │
                    │ state                            │
                    │ country                          │
                    │ postal_code                      │
                    │ customer_segment                 │
                    │ created_at                       │
                    │ updated_at                       │
                    │ dim_processed_at                 │
                    └──────────────┬───────────────────┘
                                   │
                                   │ 1:N
                                   │ (One customer can have many orders)
                                   │
                    ┌──────────────▼───────────────────┐
                    │   silver.order_fact              │
                    │   (Fact Table)                   │
                    ├──────────────────────────────────┤
                    │ PK: order_id, customer_id,       │
                    │     product_id (Composite)       │
                    │ FK: customer_id → customer_dim   │
                    │ FK: product_id → product_dim     │
                    │──────────────────────────────────│
                    │ order_id (PK)                    │
                    │ customer_id (PK, FK) ────────────┼─→ customer_dim.customer_id
                    │ product_id (PK, FK) ─────────────┼─→ product_dim.product_id
                    │ order_date                       │
                    │ order_status                     │
                    │ quantity                         │
                    │ unit_price                       │
                    │ total_amount                     │
                    │ region                           │
                    │ payment_method                   │
                    │ payment_status                   │
                    │ shipping_address                 │
                    │ created_at                       │
                    │ updated_at                       │
                    │ is_active                        │
                    │ customer_name (denormalized)     │
                    │ customer_segment (denormalized)  │
                    │ customer_city (denormalized)     │
                    │ customer_state (denormalized)    │
                    │ customer_country (denormalized)  │
                    │ product_category (denormalized)  │
                    │ brand (denormalized)             │
                    │ product_name (denormalized)      │
                    │ sku (denormalized)               │
                    │ ingestion_timestamp              │
                    │ silver_processed_at              │
                    └──────────────┬───────────────────┘
                                   │
                                   │ 1:N
                                   │ (One product can have many orders)
                                   │
                    ┌──────────────▼───────────────────┐
                    │   silver.product_dim             │
                    │   (Dimension Table)              │
                    ├──────────────────────────────────┤
                    │ PK: product_id                   │
                    │──────────────────────────────────│
                    │ product_id (PK)                  │
                    │ product_name                     │
                    │ product_category                 │
                    │ brand                            │
                    │ description                      │
                    │ unit_price                       │
                    │ cost_price                       │
                    │ sku                              │
                    │ created_at                       │
                    │ updated_at                       │
                    │ dim_processed_at                 │
                    └──────────────────────────────────┘


LEGEND:
PK = Primary Key
FK = Foreign Key
1:N = One-to-Many relationship
```

### Relationship Details

| Relationship | From Table | To Table | Type | Cardinality | Foreign Key Column |
|-------------|-----------|----------|------|-------------|-------------------|
| Customer Orders | `customer_dim` | `order_fact` | One-to-Many | 1:N | `order_fact.customer_id` → `customer_dim.customer_id` |
| Product Orders | `product_dim` | `order_fact` | One-to-Many | 1:N | `order_fact.product_id` → `product_dim.product_id` |

### Primary Keys

| Table | Primary Key | Type | Description |
|-------|------------|------|-------------|
| `silver.customer_dim` | `customer_id` | Single Column | Unique customer identifier |
| `silver.product_dim` | `product_id` | Single Column | Unique product identifier |
| `silver.order_fact` | `(order_id, customer_id, product_id)` | Composite | Combination of order, customer, and product (allows same order with multiple products) |

**Note**: In practice, `order_fact` may use `order_id` as the primary key if orders are at line-item level (one row per order line), or a composite key if orders can have multiple products. The actual implementation depends on business requirements.

---

## Dimension Tables

### 1. Customer Dimension (`silver.customer_dim`)

**Purpose**: Stores customer master data and attributes.

**Source**: `bronze.customers_raw` (from Kafka customer-topic)

**Granularity**: One row per customer

**Schema**:
| Column Name | Data Type | Description | Notes |
|------------|-----------|-------------|-------|
| `customer_id` | STRING | Customer identifier (Primary Key) | Standardized to uppercase |
| `customer_name` | STRING | Customer full name | Trimmed |
| `email` | STRING | Customer email address | Lowercase |
| `phone` | STRING | Customer phone number | Trimmed |
| `address` | STRING | Street address | |
| `city` | STRING | City | Uppercase |
| `state` | STRING | State/Province | Uppercase |
| `country` | STRING | Country | Uppercase |
| `postal_code` | STRING | Postal/ZIP code | |
| `customer_segment` | STRING | Customer segment (e.g., PREMIUM, STANDARD) | Uppercase |
| `created_at` | TIMESTAMP | Record creation timestamp | Parsed from string |
| `updated_at` | TIMESTAMP | Record update timestamp | Parsed from string |
| `dim_processed_at` | TIMESTAMP | Dimension processing timestamp | Added in Silver layer |

**Primary Key**: `customer_id`

**Business Rules**:
- Deduplicated by `customer_id`
- Latest record wins for same customer_id
- All text fields are trimmed and standardized (uppercase/lowercase)

**Relationships**:
- **One-to-Many with Order Fact**: One customer can have many orders (referenced via `order_fact.customer_id`)

---

### 2. Product Dimension (`silver.product_dim`)

**Purpose**: Stores product master data and attributes.

**Source**: `bronze.products_raw` (from Kafka product-topic)

**Granularity**: One row per product

**Schema**:
| Column Name | Data Type | Description | Notes |
|------------|-----------|-------------|-------|
| `product_id` | STRING | Product identifier (Primary Key) | Standardized to uppercase |
| `product_name` | STRING | Product name | Trimmed |
| `product_category` | STRING | Product category | Uppercase |
| `brand` | STRING | Brand name | Uppercase |
| `description` | STRING | Product description | |
| `unit_price` | DOUBLE | Current unit price | Validated (>= 0) |
| `cost_price` | DOUBLE | Cost price | Validated (>= 0) |
| `sku` | STRING | Stock Keeping Unit | Uppercase |
| `created_at` | TIMESTAMP | Record creation timestamp | Parsed from string |
| `updated_at` | TIMESTAMP | Record update timestamp | Parsed from string |
| `dim_processed_at` | TIMESTAMP | Dimension processing timestamp | Added in Silver layer |

**Primary Key**: `product_id`

**Business Rules**:
- Deduplicated by `product_id`
- Latest record wins for same product_id
- Prices validated (non-negative)
- All text fields are trimmed and standardized

**Relationships**:
- **One-to-Many with Order Fact**: One product can appear in many orders (referenced via `order_fact.product_id`)

---

## Fact Tables

### 1. Order Fact (`silver.order_fact`)

**Purpose**: Stores order transaction facts with foreign keys to dimensions.

**Source**: `bronze.orders_raw` (from Kafka order-status-topic), joined with dimension tables

**Granularity**: One row per order line item

**Schema**:
| Column Name | Data Type | Description | Notes |
|------------|-----------|-------------|-------|
| **Primary/Composite Keys** | | | |
| `order_id` | STRING | Order identifier (Part of PK) | Standardized to uppercase |
| `customer_id` | STRING | Foreign Key → customer_dim.customer_id (Part of PK) | FK: References customer_dim |
| `product_id` | STRING | Foreign Key → product_dim.product_id (Part of PK) | FK: References product_dim |
| **Measures** | | | |
| `quantity` | INTEGER | Order quantity | Validated (>= 0) |
| `unit_price` | DOUBLE | Unit price at time of order | Validated (>= 0) |
| `total_amount` | DOUBLE | Total order amount (quantity × unit_price) | Validated (>= 0) |
| **Attributes** | | | |
| `order_date` | DATE | Order date | Parsed from string |
| `order_status` | STRING | Order status (PENDING, PROCESSING, SHIPPED, DELIVERED, CANCELLED) | Standardized |
| `region` | STRING | Geographic region | Uppercase |
| `payment_method` | STRING | Payment method | Uppercase |
| `payment_status` | STRING | Payment status | Uppercase |
| `shipping_address` | STRING | Shipping address | Trimmed |
| `created_at` | TIMESTAMP | Order creation timestamp | Parsed from string |
| `updated_at` | TIMESTAMP | Order update timestamp | Parsed from string |
| `is_active` | BOOLEAN | Active order flag (PENDING, PROCESSING, SHIPPED) | |
| **Dimension Attributes (Denormalized)** | | | |
| `customer_name` | STRING | From customer_dim | Left join |
| `customer_segment` | STRING | From customer_dim | Left join |
| `customer_city` | STRING | From customer_dim | Left join |
| `customer_state` | STRING | From customer_dim | Left join |
| `customer_country` | STRING | From customer_dim | Left join |
| `product_category` | STRING | From product_dim (preferred) or order data | Left join with coalesce |
| `brand` | STRING | From product_dim | Left join |
| `product_name` | STRING | From order data | |
| `sku` | STRING | From product_dim | Left join |
| **Metadata** | | | |
| `ingestion_timestamp` | TIMESTAMP | Bronze layer ingestion timestamp | |
| `silver_processed_at` | TIMESTAMP | Silver layer processing timestamp | |

**Business Rules**:
- Left joins with dimension tables (keeps all orders even if dimension data missing)
- Product category from product_dim takes precedence (coalesce)
- All measures validated (non-negative)
- Order status standardized to predefined values
- Active flag: True for PENDING, PROCESSING, SHIPPED statuses

**Relationships**:
- `customer_id` → `customer_dim.customer_id` (Foreign Key, left join)
- `product_id` → `product_dim.product_id` (Foreign Key, left join)

---

## Gold Layer (KPIs)

### 1. Active Orders per Region (`gold.active_orders_per_region`)

**Purpose**: Aggregated KPI showing active orders count per region.

**Source**: `silver.order_fact`

**Granularity**: One row per region

**Schema**: See `semantic_model.md` for detailed schema

**Business Logic**:
- Filters: `order_date >= (current_date - 180 days)` AND `is_active = True`
- Group by: `region`
- Aggregations: COUNT(*), SUM(total_amount)

---

### 2. Order Volume Drop per Category (`gold.order_volume_drop_per_category`)

**Purpose**: Analyzes percentage change in order volume by product category.

**Source**: `silver.order_fact`

**Granularity**: One row per product category

**Schema**: See `semantic_model.md` for detailed schema

**Business Logic**:
- Compares current period (last 3 months) vs previous period (3-6 months ago)
- Group by: `product_category`
- Calculates: Order count drop %, Quantity drop %

---

## Data Flow

### Bronze → Silver

1. **Dimension Processing**:
   - `bronze.customers_raw` → `silver.customer_dim`
   - `bronze.products_raw` → `silver.product_dim`
   - Data cleaning, standardization, deduplication

2. **Fact Processing**:
   - `bronze.orders_raw` → `silver.order_fact`
   - JSON parsing, data cleaning (existing logic preserved)
   - Left joins with `customer_dim` and `product_dim`
   - Creates denormalized fact table with dimension attributes

### Silver → Gold

1. **KPI Aggregations**:
   - `silver.order_fact` → `gold.active_orders_per_region`
   - `silver.order_fact` → `gold.order_volume_drop_per_category`
   - Time-based filtering and aggregations

---

## Dimensional Model Design Principles

1. **Star Schema**: Central fact table (`order_fact`) with dimension tables
2. **Denormalization**: Dimension attributes included in fact table for query performance
3. **Slowly Changing Dimensions (SCD)**: Type 1 (overwrite) for dimensions
4. **Left Joins**: Fact table preserves all orders even if dimension data missing
5. **Data Quality**: All transformations preserve existing cleaning and validation logic

---

## Kafka Topics Schema

### Orders Topic (`order-status-topic`)

```json
{
  "order_id": "ORD-12345",
  "customer_id": "CUST-67890",
  "order_date": "2024-01-15",
  "order_status": "PENDING",
  "region": "NORTH",
  "product_category": "ELECTRONICS",
  "product_id": "PROD-001",
  "product_name": "Laptop",
  "quantity": 1,
  "unit_price": 999.99,
  "total_amount": 999.99,
  "shipping_address": "123 Main St, City, State",
  "payment_method": "CREDIT_CARD",
  "payment_status": "PAID",
  "created_at": "2024-01-15T10:30:00",
  "updated_at": "2024-01-15T10:30:00"
}
```

### Customers Topic (`customer-topic`)

```json
{
  "customer_id": "CUST-67890",
  "customer_name": "John Doe",
  "email": "john.doe@example.com",
  "phone": "+1-555-1234",
  "address": "123 Main St",
  "city": "New York",
  "state": "NY",
  "country": "USA",
  "postal_code": "10001",
  "customer_segment": "PREMIUM",
  "created_at": "2023-06-01T08:00:00",
  "updated_at": "2024-01-10T14:30:00"
}
```

### Products Topic (`product-topic`)

```json
{
  "product_id": "PROD-001",
  "product_name": "Laptop",
  "product_category": "ELECTRONICS",
  "brand": "TECHBRAND",
  "description": "High-performance laptop",
  "unit_price": 999.99,
  "cost_price": 600.00,
  "sku": "LAPTOP-001",
  "created_at": "2023-01-01T00:00:00",
  "updated_at": "2024-01-01T00:00:00"
}
```

---

## Notes

- All dimension tables use **append mode** with deduplication
- Fact table uses **append mode** to accumulate historical data
- Gold layer KPIs use **overwrite mode** for latest calculations
- All cleaning and transformation logic from original silver layer is preserved
- Dimension joins are performed in Silver layer before writing to fact table
- Gold layer reads from `order_fact` table (not from individual dimensions)

