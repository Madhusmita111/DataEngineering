# Real-Time & Batch E-Commerce Data Engineering Platform

**Live Interactive Dashboard:** https://dataengineering-dashboard-app.vercel.app/

![Architecture Diagram](docs/architecture.svg)

End-to-end cloud data engineering platform ingesting batch historical e-commerce data (Olist Brazilian E-Commerce, 1,550,922 raw records) and simulated real-time order events, processing them through a Medallion (Bronze / Silver / Gold + Quarantine) architecture on AWS & PySpark, modelling a star schema with dbt, orchestrating with Apache Airflow, and serving analytics via a live web dashboard and Power BI.

## Architecture Overview

```text
Batch (9 Olist CSVs)  ──► batch_ingestion.py (Local / S3)   ──► Bronze ──► PySpark Silver + Quarantine ──► PySpark Gold Star Schema
Streaming (Simulator) ──► streaming_producer.py (Kinesis)   ──► Consumer / Spark Micro-Batch          ──┘
                                                                                                         ▼
                                                  Power BI ◄── dbt Star Schema (15 models, 57 tests) ◄── Warehouse (SQLite / Postgres / Redshift)
                                                                       ▲
                                                         Apache Airflow (Docker) + Monitoring
```

See [architecture.md](docs/architecture.md), [er_diagram.md](docs/er_diagram.md), [data_dictionary.md](docs/data_dictionary.md), and [interview_guide.md](docs/interview_guide.md).

## Verified Results (Measured Locally on Full Olist Dataset + Stream)

- **Raw records ingested**: **1,550,922** rows across 9 Olist tables (`2016-09-04` to `2018-10-17`)
- **Geolocation deduplication**: Compressed **1,000,163** raw zip records to **19,015** unique zip prefixes (eliminating join fan-out)
- **Data Quality & Quarantine**: Quarantined **8** delivered orders missing customer delivery timestamps (`0.0080%` of orders; `0.0014%` overall), leaving **99,433** valid batch orders unified with **75** simulated streaming orders (**99,508** total Gold orders and **112,717** order items)
- **Baseline Business KPIs** ([bi_metrics_summary.json](docs/bi_metrics_summary.json)):
  - **Delivered SLA**: `7,826 / 96,478` late deliveries (**8.11%**), average delivery time **12.56 days**
  - **Top category**: `health_beauty` (**R$ 1,448,294.82** GMV across `8,841` orders)
  - **Top state**: `SP` (`41,761` orders, **R$ 6,016,805.20**)
  - **Peak month**: `2017-11` (`7,543` orders, **R$ 1,194,747.97**)

## Quick Start

```powershell
# 1. Install dependencies
uv sync --system-certs

# 2. Stage 1: Download & explore Olist dataset
.\.venv\Scripts\python.exe -m scripts.download_olist
.\.venv\Scripts\python.exe -m scripts.explore_olist

# 3. Stage 2: Batch ingestion (local Bronze or AWS S3)
.\.venv\Scripts\python.exe -m ingestion.batch_ingestion --mode local --ingestion-date 2026-12-11

# 4. Stage 3: PySpark Silver + Quarantine + Gold Star Schema
.\.venv\Scripts\python.exe -m spark.silver.transform_silver --ingestion-date 2026-12-11
.\.venv\Scripts\python.exe -m spark.gold.build_gold

# 5. Stage 4 & 8: Load local warehouse & compute BI metrics
.\.venv\Scripts\python.exe -m sql.load_warehouse --target sqlite
.\.venv\Scripts\python.exe -m scripts.run_bi_queries

# 6. Stage 5: Simulated Streaming -> Consumer & Spark Micro-Batch
.\.venv\Scripts\python.exe -m ingestion.streaming_producer --mode local --count 25
.\.venv\Scripts\python.exe -m streaming.kinesis_consumer --mode local
.\.venv\Scripts\python.exe -m spark.streaming.stream_orders

# 7. Stage 6: Start Docker PostgreSQL Warehouse + Airflow (optional when Docker is running)
docker compose -f infrastructure/docker-compose.yml up -d
```

## Testing & CI

- **Linter**: `.\.venv\Scripts\ruff.exe check .`
- **Unit & Integration Tests**: `.\.venv\Scripts\python.exe -m pytest -v`
- **dbt Project Parse**: `.\.venv\Scripts\python.exe -m dbt.cli.main parse --project-dir dbt --profiles-dir dbt --target postgres`
- **CI Workflow**: [.github/workflows/ci.yml](.github/workflows/ci.yml)
- **AWS Infrastructure (Terraform)**: [infrastructure/main.tf](infrastructure/main.tf)
- **Live Web Dashboard**: [dashboard-app/](dashboard-app/index.html) -> https://dataengineering-dashboard-app.vercel.app/
