# Order Analytics - Ecommerce Platform

A PySpark Databricks project implementing the Medallion (Bronze-Silver-Gold) architecture for order analytics on an ecommerce platform.

## Project Overview

This project processes order status data from Kafka using Spark Structured Streaming and transforms it through three layers (Bronze, Silver, Gold) to generate key performance indicators (KPIs) for business intelligence and visualization.

## Architecture

The project follows the **Medallion Architecture** pattern:

```
┌─────────────────┐
│   Kafka Topic   │
│ (order-status)  │
└────────┬────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│         BRONZE LAYER                    │
│  • Kafka Consumer (Structured Stream)   │
│  • Raw data ingestion                   │
│  • Delta Lake storage                   │
└────────┬────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│         SILVER LAYER                    │
│  • JSON parsing                         │
│  • Data cleaning & validation           │
│  • Schema enforcement                   │
│  • Delta Lake storage                   │
└────────┬────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│         GOLD LAYER                      │
│  • KPI aggregations                     │
│  • Business metrics                     │
│  • Delta Lake storage                   │
└────────┬────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│      VISUALIZATION LAYER                │
│  • Dashboards                           │
│  • Reports                              │
│  • Analytics                            │
└─────────────────────────────────────────┘
```

## Project Structure

```
order-analytics/
│
├── bronze/                          # Bronze Layer (Raw Data)
│   ├── __init__.py
│   └── kafka_consumer_bronze.py     # Kafka consumer using Structured Streaming
│
├── silver/                          # Silver Layer (Cleaned Data)
│   ├── __init__.py
│   └── data_cleaning_silver.py      # JSON parsing and data cleaning
│
├── gold/                            # Gold Layer (Aggregated KPIs)
│   ├── __init__.py
│   └── kpi_aggregations.py          # KPI calculations and aggregations
│
├── config/                          # Configuration
│   ├── __init__.py
│   └── config.py                    # Configuration parameters
│
├── utils/                           # Utility Functions
│   ├── __init__.py
│   └── spark_utils.py               # Spark session utilities
│
├── semantic_model.md                # Semantic model for KPIs
├── requirements.txt                 # Python dependencies
└── README.md                        # This file
```

## Layers Description

### 1. Bronze Layer (Raw Data)

**Purpose**: Ingests raw order status data from Kafka in microbatches.

**Key Features**:
- Kafka consumer using Spark Structured Streaming
- Microbatch processing (30-second intervals)
- Raw JSON data storage in Delta Lake
- Checkpointing for fault tolerance

**Files**:
- `bronze/kafka_consumer_bronze.py`

**Output**:
- Delta Lake table: `bronze.order_status_raw`
- Location: `/mnt/delta/order_analytics/bronze/order_status_raw`

**Schema**:
- `message_key`: Kafka message key
- `json_payload`: Raw JSON payload (string)
- `kafka_timestamp`: Kafka message timestamp
- `kafka_partition`: Kafka partition number
- `kafka_offset`: Kafka offset
- `ingestion_timestamp`: Timestamp when data was ingested

### 2. Silver Layer (Cleaned Data)

**Purpose**: Parses JSON structures, cleans data, and enforces schema.

**Key Features**:
- JSON schema validation and parsing
- Data cleaning (trimming, standardization)
- Status value normalization
- Date/timestamp conversion
- Data validation (null checks, range checks)

**Files**:
- `silver/data_cleaning_silver.py`

**Output**:
- Delta Lake table: `silver.order_status_cleaned`
- Location: `/mnt/delta/order_analytics/silver/order_status_cleaned`

**Schema**:
- `order_id`: Order identifier
- `customer_id`: Customer identifier
- `order_date`: Order date
- `order_status`: Order status (PENDING, PROCESSING, SHIPPED, DELIVERED, CANCELLED)
- `region`: Geographic region
- `product_category`: Product category
- `product_id`: Product identifier
- `product_name`: Product name
- `quantity`: Order quantity
- `unit_price`: Unit price
- `total_amount`: Total order amount
- `shipping_address`: Shipping address
- `payment_method`: Payment method
- `payment_status`: Payment status
- `created_at`: Record creation timestamp
- `updated_at`: Record update timestamp
- `ingestion_timestamp`: Bronze layer ingestion timestamp
- `silver_processed_at`: Silver layer processing timestamp
- `is_active`: Boolean flag for active orders

### 3. Gold Layer (Aggregated KPIs)

**Purpose**: Performs business-level aggregations for KPIs.

**Key Features**:
- KPI 1: Active orders per region (last 6 months)
- KPI 2: Order volume drop per product category (current vs previous period)

**Files**:
- `gold/kpi_aggregations.py`

**Output Tables**:

1. **Active Orders per Region**
   - Table: `gold.active_orders_per_region`
   - Location: `/mnt/delta/order_analytics/gold/active_orders_per_region`
   - Metrics: Count and total value of active orders per region

2. **Order Volume Drop per Category**
   - Table: `gold.order_volume_drop_per_category`
   - Location: `/mnt/delta/order_analytics/gold/order_volume_drop_per_category`
   - Metrics: Order count and quantity drop percentages per category

## Key Performance Indicators (KPIs)

### KPI 1: Active Orders per Region (Last 6 Months)

**Description**: Counts active orders (PENDING, PROCESSING, SHIPPED) per geographic region over the last 6 months.

**Use Cases**:
- Regional operational planning
- Inventory allocation
- Capacity planning
- Regional performance benchmarking

**Output Schema**:
- `kpi_date`: Calculation date
- `region`: Geographic region
- `active_orders_count`: Number of active orders
- `total_active_order_value`: Total value of active orders
- `lookback_period_days`: Lookback period (180 days)

### KPI 2: Order Volume Drop per Product Category

**Description**: Analyzes percentage change in order volume (count and quantity) by comparing current period (last 3 months) with previous period (3-6 months ago).

**Use Cases**:
- Product category performance monitoring
- Marketing campaign effectiveness
- Inventory management
- Strategic planning

**Output Schema**:
- `kpi_date`: Calculation date
- `product_category`: Product category
- `current_order_count`: Orders in current period
- `previous_order_count`: Orders in previous period
- `order_count_drop`: Percentage change in order count
- `current_total_quantity`: Total quantity in current period
- `previous_total_quantity`: Total quantity in previous period
- `quantity_drop_percentage`: Percentage change in quantity

For detailed semantic model documentation, see [semantic_model.md](semantic_model.md).

## Prerequisites

- **Databricks Runtime**: 13.3 LTS or higher (with Delta Lake and Kafka support)
- **Python**: 3.8 or higher
- **Kafka**: Kafka cluster accessible from Databricks
- **Delta Lake**: Enabled in Spark configuration

## Installation

1. **Clone or download the project**:
   ```bash
   cd /path/to/project
   ```

2. **Install Python dependencies** (if using local development):
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure Kafka and Delta Lake paths**:
   - Update `config/config.py` with your Kafka bootstrap servers and topic
   - Update Delta Lake paths according to your Databricks mount points

## Configuration

Edit `config/config.py` to configure:

- **Kafka Settings**: Bootstrap servers, topic name, starting offset
- **Delta Lake Paths**: Storage paths for Bronze, Silver, and Gold layers
- **Streaming Settings**: Trigger intervals, checkpoint locations
- **KPI Settings**: Lookback periods, active status definitions

## Usage

### Running Bronze Layer

The Bronze layer runs as a continuous streaming job:

```python
from bronze.kafka_consumer_bronze import main

if __name__ == "__main__":
    main()
```

Or run directly:
```bash
python bronze/kafka_consumer_bronze.py
```

### Running Silver Layer

The Silver layer processes data in batches (can be scheduled or triggered):

```python
from silver.data_cleaning_silver import process_bronze_to_silver

BRONZE_PATH = "/mnt/delta/order_analytics/bronze/order_status_raw"
SILVER_PATH = "/mnt/delta/order_analytics/silver/order_status_cleaned"
TABLE_NAME = "silver.order_status_cleaned"

process_bronze_to_silver(BRONZE_PATH, SILVER_PATH, TABLE_NAME)
```

Or run directly:
```bash
python silver/data_cleaning_silver.py
```

### Running Gold Layer

The Gold layer calculates KPIs (can be scheduled or triggered):

```python
from gold.kpi_aggregations import process_silver_to_gold

SILVER_PATH = "/mnt/delta/order_analytics/silver/order_status_cleaned"
GOLD_BASE_PATH = "/mnt/delta/order_analytics/gold"

process_silver_to_gold(SILVER_PATH, GOLD_BASE_PATH)
```

Or run directly:
```bash
python gold/kpi_aggregations.py
```

## Databricks Workflow

For production deployment, create a Databricks workflow with the following jobs:

1. **Bronze Job**: Continuous streaming job (runs continuously)
   - Job type: Streaming
   - Main script: `bronze/kafka_consumer_bronze.py`

2. **Silver Job**: Batch job (scheduled hourly or triggered)
   - Job type: Batch
   - Main script: `silver/data_cleaning_silver.py`
   - Schedule: Hourly (or as needed)

3. **Gold Job**: Batch job (scheduled daily or triggered)
   - Job type: Batch
   - Main script: `gold/kpi_aggregations.py`
   - Schedule: Daily (or as needed)

## Expected JSON Input Format

The Kafka topic should receive messages in the following JSON format:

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

## Data Flow

1. **Kafka → Bronze**: Raw JSON messages are ingested via Structured Streaming
2. **Bronze → Silver**: JSON is parsed, validated, and cleaned
3. **Silver → Gold**: Data is aggregated into KPIs
4. **Gold → Visualization**: KPIs are queried for dashboards and reports

## Monitoring and Maintenance

- **Checkpoint Locations**: Monitor checkpoint directories for streaming jobs
- **Delta Lake Tables**: Use `DESCRIBE HISTORY` to track table changes
- **Streaming Queries**: Monitor streaming query progress in Spark UI
- **Data Quality**: Implement data quality checks in Silver layer
- **Performance**: Optimize Delta Lake tables using `OPTIMIZE` and `ZORDER`

## Troubleshooting

### Kafka Connection Issues
- Verify Kafka bootstrap servers are accessible
- Check network connectivity and security groups
- Verify topic name and permissions

### Delta Lake Path Issues
- Ensure Delta Lake paths are properly mounted
- Check write permissions on mount points
- Verify Delta Lake libraries are installed

### Streaming Job Failures
- Check checkpoint locations are accessible
- Review Spark logs for errors
- Verify Kafka offsets are valid

## Future Enhancements

- Real-time alerting for order volume drops
- Additional KPIs (revenue trends, customer segmentation)
- Data quality monitoring and validation
- Automated testing and CI/CD integration
- Multi-tenant support
- Advanced analytics (ML models for forecasting)

## License

This project is provided as-is for educational and development purposes.

## Contact

For questions or issues, please refer to the project documentation or contact the development team.

