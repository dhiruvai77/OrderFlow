# OrderFlow — End-to-End E-Commerce Data Engineering Platform

OrderFlow is a practical data engineering portfolio project built using the **Brazilian E-Commerce Public Dataset by Olist**.

The objective is to develop a production-style e-commerce data platform covering data ingestion, transformation, data quality, dimensional modeling, data warehousing, orchestration, streaming, and business analytics.

The project is developed incrementally, beginning with a local PySpark data lake and progressively introducing additional data engineering technologies.

## 1. Project Overview

OrderFlow implements a **Medallion Architecture** with three data processing layers:

- **Bronze:** Ingest and preserve source datasets in Parquet format.
- **Silver:** Clean, standardize, transform, and validate the ingested data.
- **Gold:** Create business-oriented fact and dimension tables for analytics.

Python and PySpark process the source data locally. The eight validated Gold datasets are then loaded into a **PostgreSQL analytical warehouse** using PyArrow and Psycopg. **dbt Core** builds and tests SQL reporting views on top of those tables.

**Implemented:** Bronze, Silver, Gold, PostgreSQL, and dbt. **Planned:** orchestration, streaming, object storage, dashboards, and automated deployment.

## 2. Dataset

**Source:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset contains approximately 100,000 historical orders from a Brazilian e-commerce marketplace.

It consists of nine related CSV datasets:

| Dataset | Records |
|---|---:|
| Customers | 99,441 |
| Geolocation | 1,000,163 |
| Order items | 112,650 |
| Payments | 103,886 |
| Reviews | 99,224 |
| Orders | 99,441 |
| Products | 32,951 |
| Sellers | 3,095 |
| Category translations | 71 |

**Total source records:** 1,550,922

Raw and processed datasets are excluded from version control.

## 3. Technology Stack

### Implemented

| Technology | Version / role |
|---|---|
| Python | 3.12.10 — pipeline scripting and validation |
| Java | 17 — local Spark runtime |
| PySpark | 4.1.2 — Bronze, Silver, and Gold processing |
| Apache Parquet | Columnar storage for the local data lake |
| PyArrow | 26.0.1 — read Gold Parquet for warehouse loading |
| Psycopg | 3.3.10 — PostgreSQL `COPY` loading |
| python-dotenv | 1.2.4 — load local database environment variables |
| PostgreSQL | 18.7 — relational analytical warehouse |
| dbt Core | 1.12.8 — SQL reporting models, tests, and lineage |
| dbt-postgres | 1.11.0 — PostgreSQL adapter |
| Git and GitHub | Version control and documentation |
| Windows CMD and VS Code | Local development workflow |

### Planned

| Technology | Intended purpose |
|---|---|
| Apache Airflow | Pipeline orchestration and scheduling |
| Apache Kafka | Event streaming and real-time ingestion |
| MinIO / AWS S3 | S3-compatible / cloud object storage |
| BI dashboards | Reporting and visualization |
| Docker | Containerization and reproducible deployment |
| Cloud deployment | Hosted infrastructure and automation |

Planned technologies are not yet part of the working pipeline.

## 4. Data Architecture

```text
Olist CSV files (9 datasets)
          |
          v
  Bronze — PySpark / Parquet
          |
          v
  Silver — PySpark / Parquet
          |    typed fields, quality flags, consistency checks
          v
  Gold — PySpark / Parquet
          |    4 dimensions + 4 facts
          v
  PyArrow + Psycopg COPY
          |
          v
  PostgreSQL: analytics schema
          |    8 validated tables / 551,462 records
          v
  dbt Core: source() + SQL models + tests
          |
          v
  PostgreSQL: marts schema
          |    monthly sales / payment methods / delivery performance
          v
  BI dashboards (planned)
```

### Local data lake

```text
data/
├── raw/olist/       # Downloaded source CSV files
├── bronze/olist/    # Ingested Parquet datasets
├── silver/olist/    # Cleaned Parquet datasets
└── gold/olist/      # Dimension and fact Parquet datasets
```

### PostgreSQL database organization

| Schema | Purpose | Status |
|---|---|---|
| `staging` | Reserved for future imported and intermediate SQL tables | Created; not populated |
| `analytics` | Eight validated Gold tables loaded from Parquet | Implemented |
| `marts` | Three dbt-managed business reporting views | Implemented |

Raw and processed data remain local; they are not stored in Git. PostgreSQL complements rather than replaces the Parquet-based data lake.

## 5. Project Roadmap

### Completed

- [x] Explore and profile the nine Olist datasets.
- [x] Implement and validate Bronze ingestion using PySpark.
- [x] Implement Silver transformations and quality flags for all nine datasets.
- [x] Validate Silver schemas, keys, and relationships.
- [x] Build four Gold dimensions and four Gold facts.
- [x] Validate Gold row counts, relationships, and financial metrics.
- [x] Create the PostgreSQL `orderflow` database, schemas, and limited application login.
- [x] Load all eight Gold models into PostgreSQL with PyArrow and Psycopg `COPY`.
- [x] Pass 35 automated PostgreSQL warehouse checks.
- [x] Configure dbt Core and declare eight Gold sources.
- [x] Build three dbt reporting views.
- [x] Pass 44 dbt tests, including three business reconciliation tests.
- [x] Generate dbt documentation and lineage metadata.

### Upcoming

- [ ] Add Apache Airflow orchestration.
- [ ] Implement Kafka-based streaming.
- [ ] Integrate MinIO / AWS S3 object storage.
- [ ] Build business intelligence dashboards.
- [ ] Add Docker-based deployment and automated CI/CD.
- [ ] Explore cloud deployment and monitoring.

## 6. Bronze Layer

The Bronze Layer ingests the nine Olist CSV files and stores them as Parquet datasets.

The ingestion pipeline preserves the original source columns and adds metadata:

- `_ingested_at`
- `_source_file`

### Run Bronze ingestion

```cmd
python scripts\ingest_all.py
```

### Validate Bronze data

```cmd
python scripts\validate_bronze.py
```

### Validate review preservation

```cmd
python scripts\validate_reviews_full.py
```

The review validation compares all 99,224 review records against the source, including normalized newline handling.

## 7. Silver Layer

The Silver Layer transforms all nine Bronze datasets into standardized, typed, and validated Parquet tables.

### Main transformations

- Convert timestamp columns into Spark timestamp types.
- Convert monetary values into decimal types.
- Convert product measurements and review scores into numeric types.
- Standardize selected text columns.
- Preserve ZIP code prefixes as strings.
- Calculate delivery performance metrics.
- Create data quality indicators.
- Preserve source records while flagging identified inconsistencies.

### Silver datasets

| Dataset | Records |
|---|---:|
| orders | 99,441 |
| customers | 99,441 |
| sellers | 3,095 |
| products | 32,951 |
| order_items | 112,650 |
| payments | 103,886 |
| reviews | 99,224 |
| geolocation | 1,000,163 |
| category_translation | 71 |

### Data quality findings

The Silver pipeline identified:

- 37 unique orders with delivery-related anomalies.
- 261,831 exact duplicate excess rows in the geolocation source.
- No conversion errors in the validated transaction, review, and geolocation fields.
- No unmatched records in the six tested foreign-key relationships.

Potentially problematic records are preserved and flagged rather than automatically deleted.

### Run Silver transformations

```cmd
python scripts\silver\transform_orders.py
python scripts\silver\transform_dimensions.py
python scripts\silver\transform_transactions.py
python scripts\silver\transform_reviews.py
python scripts\silver\transform_reference_data.py
```

### Validate Silver

```cmd
python scripts\silver\validate_silver.py
```

All implemented Silver validation checks passed.

## 8. Gold Layer — Dimensional Data Modeling

The Gold Layer creates business-oriented analytical models from the cleaned Silver datasets.

It contains four dimension tables and four fact tables.

### Dimension tables

| Table | Grain | Records |
|---|---|---:|
| dim_customer | One row per customer_id | 99,441 |
| dim_seller | One row per seller_id | 3,095 |
| dim_product | One row per product_id | 32,951 |
| dim_date | One row per calendar date | 774 |

The product dimension combines product attributes with English category translations.

The date dimension covers purchase dates from September 4, 2016, to October 17, 2018.

### Fact tables

| Table | Grain | Records |
|---|---|---:|
| fct_order_items | One row per order-item line | 112,650 |
| fct_payments | One row per payment entry | 103,886 |
| fct_orders | One row per order | 99,441 |
| fct_reviews | One row per review/order combination | 99,224 |

The Gold models preserve clearly defined table grains to avoid duplicate aggregation and many-to-many join fanout.

### Run Gold transformations

```cmd
python scripts\gold\build_dimensions.py
python scripts\gold\build_product.py
python scripts\gold\build_date.py
python scripts\gold\build_order_items.py
python scripts\gold\build_payments.py
python scripts\gold\build_orders.py
python scripts\gold\build_reviews.py
```

Run the scripts in the order shown because some Gold models depend on previously generated tables.

### Validate Gold

```cmd
python scripts\gold\validate_gold.py
```

The Gold validation successfully verified:

- All eight expected table row counts.
- Primary and composite key integrity.
- Thirteen foreign-key relationships.
- Item, freight, and payment financial consistency.
- Order-level reconciliation classifications.
- Review score and response-time checks.

All implemented Gold validation checks passed.

## 9. PostgreSQL Data Warehouse and dbt (Phase 4)

### 9.1 Gold-to-PostgreSQL loading

The `orderflow` PostgreSQL database contains eight tables in `analytics`:

| Table | Grain | PostgreSQL rows |
|---|---|---:|
| `dim_customer` | Customer ID | 99,441 |
| `dim_seller` | Seller ID | 3,095 |
| `dim_product` | Product ID | 32,951 |
| `dim_date` | Calendar date | 774 |
| `fct_order_items` | Order ID + item ID | 112,650 |
| `fct_payments` | Order ID + payment sequence | 103,886 |
| `fct_orders` | Order ID | 99,441 |
| `fct_reviews` | Review ID + order ID | 99,224 |
| **Total** | | **551,462** |

The reusable loader `scripts/postgres/load_gold.py` reads Parquet in batches (2,000 records), maps Arrow types to PostgreSQL types, creates tables where needed, and transfers data using `COPY`. Each table runs in its own transaction and is validated before commit. Rerunning the loader performs a full refresh, not an incremental update.

```cmd
python scripts\postgres\load_gold.py --tables dim_customer dim_seller dim_product dim_date fct_order_items fct_payments fct_orders fct_reviews
```

Additional utilities include `scripts/postgres/test_connection.py`, `load_sellers.py` (initial proof of concept), and `inspect_gold_schemas.py`.

### 9.2 PostgreSQL warehouse validation

```cmd
python scripts\postgres\validate_warehouse.py
```

The warehouse validation completed **35/35 checks**:

| Validation area | Checks |
|---|---:|
| Gold table row counts | 8 |
| Foreign-key relationship checks | 13 |
| Financial totals and aggregation consistency | 8 |
| Payment reconciliation classification | 3 |
| Review score distribution | 3 |

All tested foreign-key relationships had zero orphans. These are data quality queries; the checks do not imply that SQL `FOREIGN KEY` constraints have been created on every table.

### 9.3 dbt project

The dbt project is located in `dbt/orderflow/`. It registers the eight `analytics` tables as dbt sources and creates three SQL **views** in the PostgreSQL `marts` schema.

| Model | Grain | Records | Key metrics |
|---|---|---:|---|
| `mart_monthly_sales` | Purchase year-month | 24 | Item counts, distinct orders, merchandise, freight, listed value |
| `mart_payment_methods` | Payment method | 5 | Entries, orders, value, average payment, share |
| `mart_delivery_performance` | Eligible delivery purchase year-month | 23 | Eligible orders, late/on-time counts, delivery days, late rate |

The sales mart reports **listed merchandise and freight**, not confirmed accounting revenue. Payment and order-item amounts are kept separate to avoid join fanout. Delivery analyses use the Gold `is_delivery_metric_eligible` flag.

```cmd
dbt debug --project-dir dbt\orderflow --profiles-dir dbt\orderflow
dbt build --project-dir dbt\orderflow --profiles-dir dbt\orderflow
dbt test --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

### 9.4 dbt data quality and lineage

The dbt project has **44 passing tests**:

| Test category | Count |
|---|---:|
| Source not-null / unique tests | 16 |
| Monthly sales model tests | 10 |
| Payment method model tests | 7 |
| Delivery performance model tests | 8 |
| Singular business reconciliation tests | 3 |

Singular SQL tests compare mart aggregates against underlying Gold facts and check delivery classification consistency. Source references use `source()`; model and test dependencies use `ref()`, enabling dbt lineage metadata.

Generate and serve local documentation:

```cmd
dbt docs generate --project-dir dbt\orderflow --profiles-dir dbt\orderflow
dbt docs serve --project-dir dbt\orderflow --profiles-dir dbt\orderflow --port 8080
```

Open `http://localhost:8080` while the docs server is running. Generated `target/` and `logs/` files are not version-controlled.

**Detailed design:** [PostgreSQL and dbt Architecture](docs/postgresql_dbt_architecture.md).

## 10. Business Insights

The Gold Layer produces reusable business measures for sales analysis, financial reconciliation, delivery performance, and customer satisfaction.

### Financial overview

| Metric | Value |
|---|---:|
| Merchandise value | R$13,591,643.70 |
| Freight charges | R$2,251,909.54 |
| Total listed merchandise and freight | R$15,843,553.24 |
| Total recorded payments | R$16,008,872.12 |

These values describe listed transaction amounts and recorded payments. They do not necessarily represent recognized revenue.

### Order financial reconciliation

| Category | Orders |
|---|---:|
| Reconciled | 98,362 |
| Mismatched | 303 |
| Not comparable | 776 |

An order is considered reconciled when recorded payments and listed item-plus-freight values are both available and differ by no more than R$0.01.

### Customer satisfaction and delivery performance

| Metric | On-time | Late |
|---|---:|---:|
| Review records | 89,921 | 6,409 |
| Average review score | 4.29 | 2.27 |
| Negative review percentage | 9.27% | 62.41% |
| Average delivery duration | 11.00 days | 33.84 days |

This analysis indicates a strong association between delivery delays and lower customer satisfaction.

The results are observational and should not be interpreted as proof of causation.

## 11. Project Documentation

Detailed project documentation is available in the `docs/` directory:

- [Data Profiling](docs/data_profiling.md)
- [Bronze Layer Architecture](docs/bronze_architecture.md)
- [Silver Layer Architecture](docs/silver_architecture.md)
- [Gold Layer Architecture](docs/gold_architecture.md)
- [PostgreSQL and dbt Architecture](docs/postgresql_dbt_architecture.md)

## 12. Getting Started

### Prerequisites

- Windows CMD, Git, and Python 3.12.
- Java 17 and a compatible PySpark/Hadoop local setup for rebuilding Bronze, Silver, and Gold.
- PostgreSQL 18 (tested with 18.7), running on `localhost:5432`.
- Access to the Olist CSV dataset (not included in this repository).

> **Windows note:** This development machine's Application Control policy blocked the Hadoop native DLL. Phase 4 reads the already-created Gold Parquet datasets directly through PyArrow, avoiding that DLL. Rebuilding Bronze–Gold with PySpark on another Windows machine may require an approved, working Hadoop native environment or a Linux/container setup. Do not disable security controls as a workaround.

### Clone and activate the environment

```cmd
git clone https://github.com/dhiruvai77/OrderFlow.git
cd OrderFlow
python -m venv .venv
.venv\Scripts\activate.bat
```

### Install dependencies

For Bronze–Gold processing:

```cmd
python -m pip install pandas pyspark==4.1.2
```

For PostgreSQL loading and dbt (versions tested in Phase 4):

```cmd
python -m pip install pyarrow==26.0.1 psycopg==3.3.10 python-dotenv==1.2.4 dbt-core==1.12.8 dbt-postgres==1.11.0
python -m pip check
```

The loader uses **Psycopg 3**, without the optional `psycopg[binary]` package. `dbt-postgres` installs its own PostgreSQL driver. Package installation and support may vary by platform and Python version.

### Download the data and run Bronze–Gold

Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and place the nine CSV files under `data/raw/olist/`.

```cmd
python scripts\inspect_data.py
python scripts\ingest_all.py
python scripts\validate_bronze.py
python scripts\validate_reviews_full.py

python scripts\silver\transform_orders.py
python scripts\silver\transform_dimensions.py
python scripts\silver\transform_transactions.py
python scripts\silver\transform_reviews.py
python scripts\silver\transform_reference_data.py
python scripts\silver\validate_silver.py

python scripts\gold\build_dimensions.py
python scripts\gold\build_product.py
python scripts\gold\build_date.py
python scripts\gold\build_order_items.py
python scripts\gold\build_payments.py
python scripts\gold\build_orders.py
python scripts\gold\build_reviews.py
python scripts\gold\validate_gold.py
```

### Configure PostgreSQL and credentials

Create a PostgreSQL database named `orderflow`, with `staging`, `analytics`, and `marts` schemas. Create a non-superuser login `orderflow_app` with `CONNECT` permission and `USAGE, CREATE` permissions on the three schemas. The `docs/postgresql_dbt_architecture.md` document explains the implemented design.

Create a local `.env` file in the repository root (do **not** commit it):

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=orderflow
DB_USER=orderflow_app
DB_PASSWORD=YOUR_LOCAL_PASSWORD
```

From the OrderFlow root CMD session with `.venv` active, test the connection and load Gold data:

```cmd
python scripts\postgres\test_connection.py
python scripts\postgres\load_gold.py --tables dim_customer dim_seller dim_product dim_date fct_order_items fct_payments fct_orders fct_reviews
python scripts\postgres\validate_warehouse.py
```

Then build and test dbt views:

```cmd
dbt debug --project-dir dbt\orderflow --profiles-dir dbt\orderflow
dbt build --project-dir dbt\orderflow --profiles-dir dbt\orderflow
dbt test --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

The dbt profile references environment variables instead of embedding credentials. Keep `.env`, local data, dbt build artifacts, and dbt logs outside version control.

## 13. Current Limitations

OrderFlow is a locally validated portfolio implementation, not a fully deployed production service.

- Storage is local Parquet plus a local PostgreSQL warehouse, not yet object storage.
- Ingestion and Gold-to-PostgreSQL loading are full-refresh processes, not incremental CDC.
- Jobs are run manually rather than scheduled and monitored by an orchestrator.
- The dataset is historical; Kafka streaming and live ingestion are not implemented.
- Data quality covers defined schemas, relationships, totals, and business rules; it is not an exhaustive field-by-field comparison for all warehouse rows.
- The dbt reporting layer contains three views; no BI dashboard or cloud deployment is implemented yet.
- PostgreSQL and dbt depend on a locally configured database, credentials, and source files not distributed with the repository.
- Local Windows application-control policies can affect native Spark/Hadoop dependencies.

These are candidates for subsequent phases, not missing steps in the completed Phase 4 integration.

## 14. Next Phase

**Phase 4 (PostgreSQL and dbt) is implemented and validated locally.** The next planned milestone is pipeline **orchestration with Apache Airflow**, followed by additional work on streaming, object storage, visualization, containerization, and cloud deployment.

---

**Project status:** Phases 1–4 implemented and validated locally. Eight PostgreSQL Gold tables (551,462 records), three dbt marts, 35 PostgreSQL validation checks, and 44 dbt tests. Future platform capabilities remain planned.
