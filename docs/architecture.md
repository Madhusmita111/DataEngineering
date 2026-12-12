# Architecture & Data Lake Design

## 1. End-to-End Platform Architecture

```mermaid
flowchart LR
    subgraph Sources
        B["Batch Source: Olist CSVs (9 tables)"]
        S["Streaming Source: Python Order Simulator"]
    end

    subgraph Ingestion
        BI["batch_ingestion.py (Python + boto3)"]
        KP["streaming_producer.py (Kinesis PutRecords)"]
    end

    subgraph Lake["Amazon S3 / Local Lakehouse"]
        BR["Bronze Layer (Raw immutable files)"]
        SI["Silver Layer (Cleaned, typed, deduplicated Parquet)"]
        QU["Quarantine Layer (Rejected/invalid records + reasons)"]
        GO["Gold Layer (Star-schema facts & dimensions)"]
    end

    subgraph Processing
        SP["PySpark (Local -> AWS Glue)"]
        KC["Kinesis Consumer / Spark Structured Streaming"]
    end

    subgraph Warehouse["Data Warehouse & Transformation"]
        WH["PostgreSQL (Local) -> Amazon Redshift Serverless"]
        DBT["dbt (Staging -> Intermediate -> Marts + Data Quality Tests)"]
    end

    subgraph Orchestration & BI
        AF["Apache Airflow (Docker) - Scheduling, Retries, Alerts"]
        PBI["Power BI Dashboard"]
    end

    B --> BI --> BR
    S --> KP --> KC --> BR
    BR --> SP --> SI
    SP --> QU
    SI --> GO --> WH --> DBT --> PBI
    AF -. orchestrates .-> BI
    AF -. orchestrates .-> SP
    AF -. orchestrates .-> DBT
```

## 2. Data Lake Structure (Bronze / Silver / Gold + Quarantine)

Whether stored locally under `data/` (for zero-cost local development) or in Amazon S3 (`s3://ecommerce-de-platform-<env>/`), the bucket/folder layout follows an identical partitioning convention:

```text
<lake-root>/
├── bronze/
│   ├── batch/
│   │   ├── olist_orders/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_order_items/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_order_payments/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_order_reviews/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_customers/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_products/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_sellers/ingestion_date=YYYY-MM-DD/*.csv
│   │   ├── olist_geolocation/ingestion_date=YYYY-MM-DD/*.csv
│   │   └── product_category_translation/ingestion_date=YYYY-MM-DD/*.csv
│   └── streaming/
│       └── live_orders/event_date=YYYY-MM-DD/*.json
│
├── silver/
│   ├── orders/purchase_year=YYYY/purchase_month=MM/*.parquet
│   ├── order_items/*.parquet
│   ├── order_payments/*.parquet
│   ├── order_reviews/*.parquet
│   ├── customers/*.parquet
│   ├── products/*.parquet
│   ├── sellers/*.parquet
│   ├── geolocation/*.parquet
│   └── live_orders/event_date=YYYY-MM-DD/*.parquet
│
├── quarantine/
│   └── <entity>/run_date=YYYY-MM-DD/*.parquet
│
└── gold/
    ├── fact_orders/order_year=YYYY/order_month=MM/*.parquet
    ├── fact_order_items/*.parquet
    ├── dim_customer/*.parquet
    ├── dim_product/*.parquet
    ├── dim_seller/*.parquet
    └── dim_date/*.parquet
```

## 3. Why Each Layer Exists

| Layer | Format | Contract & Guarantees |
| :--- | :--- | :--- |
| **Bronze** | Raw CSV / JSON | Exact copy of source data plus ingestion metadata (`_ingested_at`, `_source_file`). Never modified in place; enables full replay. |
| **Silver** | Parquet (Snappy) | Enforced schemas, UTC/ISO timestamps, deduplicated primary keys, standardized strings, null handling. Invalid rows routed to **Quarantine** with `quarantine_reason`. |
| **Gold** | Parquet + Warehouse Tables | Business-ready dimensional model (star schema) with calculated metrics (`is_late_delivery`, `delivery_days`, `order_total_brl`) and clear separation of `source_system` (`olist_batch` vs `kinesis_stream`). |
