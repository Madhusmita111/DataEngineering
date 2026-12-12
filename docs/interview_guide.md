# Architecture & Interview Study Guide

This guide explains **what each technology is, why it is used, how it works internally in this repository, and how to defend every design choice in interviews**.

---

## 1. Medallion Lakehouse (Bronze / Silver / Gold + Quarantine)
- **What & Why**: Separates raw immutable ingestion (**Bronze**), cleaned/validated/typed tables (**Silver**), business-ready dimensional models (**Gold**), and rejected rows (**Quarantine**).
- **How it works here**:
  - `ingestion/batch_ingestion.py` writes raw CSVs into `ingestion_date=YYYY-MM-DD/` partitions with a SHA-256 manifest.
  - `spark/bronze/bronze_ingest.py` converts raw CSVs to Parquet with lineage columns (`_ingestion_date`, `_source_file`, `_ingested_at_utc`).
  - `spark/silver/transform_silver.py` enforces types, fixes source column typos (`product_name_lenght`), and splits invalid rows into `data/quarantine/` with `quarantine_reason`.
- **Interview takeaway**: *"Instead of dropping bad rows silently or crashing the whole pipeline on 8 malformed records out of 99,441 orders, we isolate them in a Quarantine layer with a reason code and alert if quarantine rate crosses 5%."*

## 2. Real Olist Data Engineering Decisions
1. **`customer_id` vs `customer_unique_id`**: In Olist, `customer_id` is regenerated per order (`99,441` unique), while `customer_unique_id` identifies the actual person (`96,096` unique). Using `customer_id` for RFM/retention would falsely show zero repeat buyers.
2. **Geolocation Fan-out Prevention**: `olist_geolocation_dataset.csv` has `1,000,163` rows (`261,831` exact duplicates) across only `19,015` zip prefixes. Joining raw geolocation to customers would multiply order rows by ~50x. We aggregate geolocation to 1 row per `geolocation_zip_code_prefix` in Silver before building `dim_customer` and `dim_seller`.
3. **Spark SQL 3-Valued NULL Logic**: Checking `product_weight_g < 0` evaluates to `NULL` when `product_weight_g` is `NULL`, and `NOT (NULL)` is still `NULL` (silently dropping 2 valid products). Wrapping the rule in `F.coalesce(invalid_cond, F.lit(False))` ensures every row goes deterministically to either Silver or Quarantine.
4. **Multiline CSV Comments**: `olist_order_reviews_dataset.csv` has `99,224` logical records spanning `104,719` raw lines due to embedded newlines in review messages. Both `csv.reader` and Spark `multiLine=True, escape='"'` are required so rows aren't split mid-comment.

## 3. Batch + Streaming Integration
- **How they stay separate yet unified**: Both batch (`olist_batch`) and streaming (`kinesis_stream`) flow into `fact_orders` and `fact_order_items` tagged with `source_system`. Streaming `order_id`s use the `stream_` prefix, enforced by `dbt/tests/assert_batch_stream_source_isolation.sql`.
- **Dual-mode cost consciousness**: Local mode uses filesystem Bronze + SQLite/Postgres + Spark `availableNow` micro-batches; AWS mode switches seamlessly via env vars to S3, Kinesis Data Streams, AWS Glue, and Redshift Serverless (provisioned via `infrastructure/main.tf` with an $80\%$-threshold AWS Budget guard).

## 4. Partitioning, Incremental Models & Warehouse Design
- **Data Lake Partitioning**: `fact_orders` is partitioned by `(order_year, order_month)` so monthly trend queries prune historical partitions rather than scanning the full dataset.
- **Redshift Physical Design** (`sql/redshift_ddl.sql`): `dim_*` tables use `DISTSTYLE ALL` (broadcast-like local copies on every compute node) while `fact_orders` uses `DISTKEY(customer_id)` and `SORTKEY(order_date_key, source_system)`.
- **dbt Modeling & Testing**: Staging views (`stg_*`), business logic views (`int_customer_rfm`, `int_category_performance`), materialized marts (`mart_fact_orders` with `materialized='incremental'`), and **57 dbt data tests** (`unique`, `not_null`, `relationships`, `accepted_values`, and 3 custom SQL assertions).
