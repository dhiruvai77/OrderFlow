
# OrderFlow — End-to-End E-Commerce Data Engineering Platform

OrderFlow is a containerized data engineering portfolio project built using the **Brazilian E-Commerce Public Dataset by Olist**.

The platform implements a complete batch data engineering workflow, covering data ingestion, transformation, data quality, dimensional modeling, analytical warehousing, SQL transformation and workflow orchestration.

The entire pipeline can be executed through a single Apache Airflow DAG, transforming nine raw CSV datasets into validated business reporting marts.

**Project status: v1.0 — Completed**

OrderFlow v1.0 is a fully implemented and locally validated end-to-end batch data engineering platform, completed on 24 December 2026. All five implementation phases have been successfully executed and documented.

## 1. Project Highlights

| Metric | Verified Result |
|---|---:|
| Raw datasets | 9 |
| Source records | 1,550,922 |
| Bronze datasets | 9 |
| Silver datasets | 9 |
| Gold dimensions and facts | 8 |
| PostgreSQL records | 551,462 |
| PostgreSQL validation checks | 35/35 |
| dbt reporting marts | 3 |
| dbt tests passed | 44/44 |
| End-to-end Airflow tasks | 21/21 |
| Observed full pipeline runtime | 13m 32s |

## 2. Dataset

**Source:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset contains approximately 100,000 historical orders from a Brazilian e-commerce marketplace.

| Dataset | Records |
|---|---:|
| Customers | 99,441 |
| Geolocation | 1,000,163 |
| Orders | 99,441 |
| Order items | 112,650 |
| Payments | 103,886 |
| Reviews | 99,224 |
| Products | 32,951 |
| Sellers | 3,095 |
| Category translations | 71 |
| **Total** | **1,550,922** |

Raw and processed datasets are excluded from version control.

## 3. Technology Stack

### Implemented Technologies

| Technology | Version / Role |
|---|---|
| Python | 3.12 — Pipeline development |
| PySpark | 4.1.2 — Distributed processing engine in local mode |
| Pandas | 3.1.1 — Data validation |
| Java | 17 on Windows; OpenJDK 21 in Docker |
| Apache Parquet | Columnar data lake storage |
| PyArrow | 26.0.1 — Parquet-to-warehouse loading |
| Psycopg | 3.3.10 — PostgreSQL COPY operations |
| PostgreSQL | 18.7 — Analytical warehouse |
| dbt Core | 1.12.8 — SQL transformations and testing |
| dbt-postgres | 1.11.0 — PostgreSQL adapter |
| Apache Airflow | 3.4.1 — Workflow orchestration |
| Docker and Docker Compose | Containerized development environment |
| WSL2 | Linux container runtime on Windows |
| Git and GitHub | Version control |
| VS Code and Windows CMD | Development workflow |

### Optional Future Technologies

The following technologies are outside the completed v1.0 scope:

- Apache Kafka — Event streaming.
- MinIO / AWS S3 — Object storage.
- Business intelligence dashboards.
- Automated CI/CD and cloud deployment.
- Production monitoring and observability.

## 4. Data Architecture

```mermaid
flowchart TD
    RAW["Olist CSV Files<br/>9 Source Datasets"]

    subgraph LAKE["Medallion Data Lake"]
        BRONZE["Bronze<br/>Raw Parquet Ingestion"]
        SILVER["Silver<br/>Cleaning and Validation"]
        GOLD["Gold<br/>4 Dimensions + 4 Facts"]
    end

    subgraph WAREHOUSE["PostgreSQL Analytical Warehouse"]
        ANALYTICS["Analytics Schema<br/>8 Tables"]
        DBT["dbt Core<br/>SQL Models and Tests"]
        MARTS["Marts Schema<br/>3 Reporting Views"]
    end

    AIRFLOW["Apache Airflow<br/>21 Orchestrated Tasks"]

    RAW --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    GOLD --> ANALYTICS
    ANALYTICS --> DBT
    DBT --> MARTS

    AIRFLOW -. Orchestrates .-> BRONZE
    AIRFLOW -. Orchestrates .-> SILVER
    AIRFLOW -. Orchestrates .-> GOLD
    AIRFLOW -. Orchestrates .-> ANALYTICS
    AIRFLOW -. Orchestrates .-> DBT

    MARTS -. Future enhancement .-> BI["Optional BI Dashboard"]
```

The platform uses Medallion Architecture to separate raw ingestion, cleaned data and business-oriented analytical models.

Apache Airflow orchestrates the processing stages, enforces task dependencies and provides execution monitoring.

## 5. Bronze Layer — Data Ingestion

The Bronze layer ingests all nine Olist CSV datasets and stores them in Apache Parquet format.

### Key Features

- Preservation of original source columns.
- UTF-8 text preservation.
- Explicit CSV parsing configuration.
- Source filename metadata.
- Ingestion timestamp metadata.
- Source and target row-count validation.

The following metadata columns are added:

- `_ingested_at`
- `_source_file`

### Validation Results

- Nine datasets successfully ingested.
- All 1,550,922 source records validated.
- Original source columns preserved.
- All 99,224 review records compared against their source.
- Zero review field mismatches, including normalized newline handling.

### Core Scripts

```text
scripts/
├── ingest_all.py
├── validate_bronze.py
└── validate_reviews_full.py
```

## 6. Silver Layer — Data Transformation

The Silver layer transforms the Bronze datasets into standardized, typed and validated Parquet tables.

### Transformations

- Timestamp conversion.
- Decimal conversion for monetary values.
- Numeric conversion for product measurements and review scores.
- Text standardization.
- ZIP code prefix preservation.
- Delivery duration calculations.
- Late delivery classification.
- Data quality flags.
- Referential integrity validation.

### Data Quality Findings

- 37 unique orders with delivery-related anomalies.
- 261,831 exact duplicate excess rows in the geolocation dataset.
- Zero conversion errors in the validated transaction, review and geolocation fields.
- Zero unmatched records across the six tested foreign-key relationships.

Potentially problematic records are preserved and flagged rather than automatically removed.

All nine Silver datasets and implemented validation checks successfully passed.

## 7. Gold Layer — Dimensional Data Modeling

The Gold layer implements dimensional models for business analytics.

### Dimension Tables

| Table | Grain | Records |
|---|---|---:|
| dim_customer | One row per customer ID | 99,441 |
| dim_product | One row per product ID | 32,951 |
| dim_seller | One row per seller ID | 3,095 |
| dim_date | One row per calendar date | 774 |

The product dimension includes English category translations.

The date dimension covers purchase dates from September 4, 2016, to October 17, 2018.

### Fact Tables

| Table | Grain | Records |
|---|---|---:|
| fct_order_items | One row per order-item line | 112,650 |
| fct_payments | One row per payment entry | 103,886 |
| fct_orders | One row per order | 99,441 |
| fct_reviews | One row per review/order combination | 99,224 |

**Total Gold records: 551,462.**

The Gold models preserve clearly defined table grains to avoid duplicate aggregation and many-to-many join fanout.

### Gold Validation

- Expected table row counts.
- Primary and composite key integrity.
- Thirteen foreign-key relationships.
- Merchandise, freight and payment consistency.
- Order payment reconciliation classifications.
- Review score and response-time validation.

All implemented Gold validation checks passed.

## 8. PostgreSQL Warehouse and dbt

### 8.1 PostgreSQL Database Architecture

The analytical warehouse is implemented in PostgreSQL 18.7.

| Schema | Purpose |
|---|---|
| staging | Reserved for future intermediate SQL tables |
| analytics | Eight validated Gold tables |
| marts | Three dbt-managed reporting views |

The Gold datasets are loaded using PyArrow and Psycopg COPY.

The reusable loader processes Parquet data in batches of 2,000 records, maps Arrow data types to PostgreSQL types and validates each table before committing its transaction.

The current loading strategy is a full refresh rather than incremental change data capture.

### 8.2 Warehouse Validation

| Validation Area | Checks |
|---|---:|
| Table row counts | 8 |
| Referential relationships | 13 |
| Financial and aggregation consistency | 8 |
| Payment reconciliation | 3 |
| Review score distribution | 3 |
| **Total** | **35** |

All 35 warehouse checks passed.

The relationship checks are data quality queries and do not imply that physical foreign-key constraints exist on every warehouse table.

### 8.3 dbt Reporting Models

The dbt project is located in `dbt/orderflow/`.

It registers the eight analytical tables as sources and creates three business reporting views.

| Model | Records | Description |
|---|---:|---|
| mart_monthly_sales | 24 | Monthly listed merchandise and freight |
| mart_payment_methods | 5 | Payment method distribution and value |
| mart_delivery_performance | 23 | Delivery performance and late delivery rates |

### 8.4 dbt Testing

| Test Category | Tests |
|---|---:|
| Source uniqueness and not-null tests | 16 |
| Monthly sales tests | 10 |
| Payment method tests | 7 |
| Delivery performance tests | 8 |
| Business reconciliation tests | 3 |
| **Total** | **44** |

All 44 dbt tests passed.

The project uses `source()` and `ref()` references to maintain explicit lineage and dependencies.

Detailed implementation:

[PostgreSQL and dbt Architecture](docs/postgresql_dbt_architecture.md)

## 9. Apache Airflow Orchestration

Phase 5 introduces Apache Airflow and Docker-based execution of the complete data engineering pipeline.

### Implemented DAGs

| DAG | Tasks | Purpose |
|---|---:|---|
| orderflow_smoke_test | 2 | Verify Airflow runtime and XCom communication |
| orderflow_warehouse_refresh | 4 | Refresh PostgreSQL and dbt from existing Gold datasets |
| orderflow_end_to_end | 21 | Execute the complete raw-to-marts pipeline |

### Airflow Execution Architecture

| Pipeline Stage | Tasks |
|---|---:|
| Bronze ingestion and validation | 3 |
| Silver transformation and validation | 6 |
| Gold dimensional modeling and validation | 8 |
| PostgreSQL loading and validation | 3 |
| dbt build and testing | 1 |
| **Total** | **21** |

### Reliability Features

- Explicit task dependencies.
- Failure propagation using subprocess execution checks.
- Maximum one active run per DAG.
- Sequential task execution for resource efficiency.
- Configurable cron scheduling.
- Manual execution by default.
- Disabled historical catchup.
- Task execution timeouts.
- PostgreSQL connection retries.
- Warehouse loading retries.
- Data quality gates between processing layers.

### End-to-End DAG

![OrderFlow end-to-end DAG](docs/images/airflow/end_to_end_graph.png)

### Successful Pipeline Execution

![Successful end-to-end Airflow run](docs/images/airflow/end_to_end_grid.png)

### Warehouse Refresh DAG

![Warehouse refresh execution](docs/images/airflow/warehouse_refresh_success.png)

### dbt Validation Results

![Successful dbt build and tests](docs/images/airflow/dbt_validation_success.png)

## 10. Execution Results

All 21 tasks in the complete end-to-end DAG successfully executed on 24 December 2026.

**Run ID:** `full_pipeline_001`

| Pipeline | Tasks | Observed Runtime |
|---|---:|---|
| Warehouse refresh | 4 | 1m 16s |
| Bronze ingestion and validation | 3 | 2m 19s |
| Bronze and Silver | 9 | 5m 7s |
| Bronze, Silver and Gold | 17 | 10m 6s |
| Complete end-to-end pipeline | 21 | 13m 32s |

Final validation results:

```text
ALL BRONZE VALIDATIONS PASSED
ALL SILVER VALIDATIONS PASSED
ALL GOLD VALIDATIONS PASSED

PostgreSQL checks passed: 35
PostgreSQL checks failed: 0

dbt PASS=47 WARN=0 ERROR=0 SKIP=0 TOTAL=47
```

The 47 successful dbt operations include three reporting models and 44 data tests.

These execution times are observed local development benchmarks, not production performance guarantees.

## 11. Business Insights

### Financial Overview

| Metric | Value |
|---|---:|
| Merchandise value | R$13,591,643.70 |
| Freight charges | R$2,251,909.54 |
| Total listed merchandise and freight | R$15,843,553.24 |
| Total recorded payments | R$16,008,872.12 |

These values describe listed transaction amounts and recorded payments. They do not necessarily represent recognized accounting revenue.

### Order Payment Reconciliation

| Category | Orders |
|---|---:|
| Reconciled | 98,362 |
| Mismatched | 303 |
| Not comparable | 776 |

An order is classified as reconciled when recorded payments and listed item-plus-freight values are both available and differ by no more than R$0.01.

### Customer Satisfaction and Delivery

| Metric | On-time | Late |
|---|---:|---:|
| Review records | 89,921 | 6,409 |
| Average review score | 4.29 | 2.27 |
| Negative review percentage | 9.27% | 62.41% |
| Average delivery duration | 11.00 days | 33.84 days |

These results indicate an association between delayed deliveries and lower customer satisfaction.

The findings are observational and do not establish causation.

## 12. Project Structure

```text
OrderFlow/
├── airflow/
│   ├── dags/
│   │   ├── orderflow_smoke_test.py
│   │   ├── orderflow_warehouse_refresh.py
│   │   └── orderflow_end_to_end.py
│   ├── compose.yaml
│   ├── Dockerfile
│   └── Dockerfile.dockerignore
├── data/
│   ├── raw/olist/
│   ├── bronze/olist/
│   ├── silver/olist/
│   └── gold/olist/
├── dbt/
│   └── orderflow/
├── docs/
│   ├── images/airflow/
│   ├── data_profiling.md
│   ├── bronze_architecture.md
│   ├── silver_architecture.md
│   ├── gold_architecture.md
│   ├── postgresql_dbt_architecture.md
│   └── airflow_orchestration_architecture.md
├── scripts/
│   ├── silver/
│   ├── gold/
│   ├── postgres/
│   └── ...
├── .env.example
├── .gitignore
├── requirements.txt
├── requirements-phase4.txt
├── requirements-phase5.txt
└── README.md
```

The data directory represents the local runtime structure. Raw and processed datasets are not included in the repository.

## 13. Getting Started

### 13.1 Prerequisites

- Git.
- Docker Desktop with Linux containers and WSL2.
- PostgreSQL configured on the host computer.
- Access to the Olist CSV dataset.
- Sufficient local memory and storage.

Python 3.12 and Java are included in the custom Docker runtime. A separate local Python environment is only required when executing the scripts directly on Windows.

### 13.2 Clone the Repository

```cmd
git clone https://github.com/dhiruvai77/OrderFlow.git
cd OrderFlow
```

### 13.3 Download Source Data

Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and place all nine CSV files inside:

```text
data/raw/olist/
```

### 13.4 Configure PostgreSQL

Create the following:

- Database: `orderflow`
- Schemas: `staging`, `analytics`, `marts`
- Application login: `orderflow_app`

The application login requires database CONNECT permission and USAGE and CREATE permissions on the project schemas.

See the [PostgreSQL architecture documentation](docs/postgresql_dbt_architecture.md) for additional configuration details.

### 13.5 Configure Environment Variables

Copy the provided configuration template if a local `.env` file does not already exist:

```cmd
copy .env.example .env
```

Set your local PostgreSQL password in the `.env` file.

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=orderflow
DB_USER=orderflow_app
DB_PASSWORD=YOUR_LOCAL_PASSWORD
ORDERFLOW_SCHEDULE=
```

The Docker Compose configuration overrides the database hostname with `host.docker.internal` inside the container.

Never commit the actual `.env` file.

### 13.6 Build the Docker Image

```cmd
docker desktop start
docker compose -f airflow\compose.yaml build
```

### 13.7 Start Airflow

```cmd
docker compose -f airflow\compose.yaml up -d
```

Verify the running service:

```cmd
docker compose -f airflow\compose.yaml ps
```

Airflow UI:

http://localhost:8081

Retrieve the generated local development password:

```cmd
docker compose -f airflow\compose.yaml exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Log in using the admin account.

### 13.8 Execute the Complete Pipeline

Ensure the standalone warehouse refresh DAG is not executing.

```cmd
docker compose -f airflow\compose.yaml exec -T airflow airflow dags unpause orderflow_end_to_end

docker compose -f airflow\compose.yaml exec -T airflow airflow dags trigger orderflow_end_to_end
```

Monitor execution through the dashboard or CMD:

```cmd
docker compose -f airflow\compose.yaml exec -T airflow airflow dags list-runs orderflow_end_to_end
```

### 13.9 Optional Scheduling

Manual execution is the default.

To configure daily execution at 02:00 UTC, set:

```dotenv
ORDERFLOW_SCHEDULE="0 2 * * *"
```

Apply the configuration:

```cmd
docker compose -f airflow\compose.yaml up -d --force-recreate
```

The DAG must be unpaused for automatic execution.

The host machine, Docker Desktop, Airflow and PostgreSQL must remain operational.

Cron timetable configuration has been verified without running an actual scheduled refresh.

### 13.10 Stop Airflow

```cmd
docker compose -f airflow\compose.yaml stop
```

This preserves the Airflow metadata and Docker-managed data lake.

Do not remove the Docker volumes unless a complete reset is intended.

## 14. Local Development Without Airflow

The original Windows development workflow remains available.

### Create the Virtual Environment

```cmd
python -m venv .venv
.venv\Scripts\activate.bat
```

### Install Dependencies

```cmd
python -m pip install -r requirements.txt
python -m pip install -r requirements-phase4.txt
python -m pip install -r requirements-phase5.txt
python -m pip check
```

A compatible Windows Java and Hadoop environment is required for native local Spark execution.

The development machine previously experienced a Windows application-control restriction affecting the Hadoop native DLL. The Linux containerized workflow avoids that Windows-specific dependency problem. Security controls should not be disabled as a workaround.

### Execute Bronze

```cmd
python scripts\ingest_all.py
python scripts\validate_bronze.py
python scripts\validate_reviews_full.py
```

### Execute Silver

```cmd
python scripts\silver\transform_orders.py
python scripts\silver\transform_dimensions.py
python scripts\silver\transform_transactions.py
python scripts\silver\transform_reviews.py
python scripts\silver\transform_reference_data.py
python scripts\silver\validate_silver.py
```

### Execute Gold

```cmd
python scripts\gold\build_dimensions.py
python scripts\gold\build_product.py
python scripts\gold\build_date.py
python scripts\gold\build_order_items.py
python scripts\gold\build_payments.py
python scripts\gold\build_orders.py
python scripts\gold\build_reviews.py
python scripts\gold\validate_gold.py
```

### Load and Validate PostgreSQL

```cmd
python scripts\postgres\test_connection.py
python scripts\postgres\load_gold.py --tables dim_customer dim_seller dim_product dim_date fct_order_items fct_payments fct_orders fct_reviews
python scripts\postgres\validate_warehouse.py
```

### Execute dbt

Ensure the required DB_HOST, DB_USER, DB_PASSWORD and DB_NAME environment variables are available to the local dbt process.

```cmd
dbt debug --project-dir dbt\orderflow --profiles-dir dbt\orderflow

dbt build --project-dir dbt\orderflow --profiles-dir dbt\orderflow

dbt test --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

Generate dbt documentation:

```cmd
dbt docs generate --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

## 15. Project Documentation

- [Data Profiling](docs/data_profiling.md)
- [Bronze Layer Architecture](docs/bronze_architecture.md)
- [Silver Layer Architecture](docs/silver_architecture.md)
- [Gold Layer Architecture](docs/gold_architecture.md)
- [PostgreSQL and dbt Architecture](docs/postgresql_dbt_architecture.md)
- [Airflow Orchestration Architecture](docs/airflow_orchestration_architecture.md)

## 16. Release Scope and Future Enhancements

### Version 1.0 — Completed

- [x] Phase 1 — Bronze ingestion with PySpark.
- [x] Phase 2 — Silver data transformation and quality validation.
- [x] Phase 3 — Gold dimensional data modeling.
- [x] Phase 4 — PostgreSQL warehouse and dbt.
- [x] Phase 5 — Apache Airflow orchestration and containerization.
- [x] End-to-end pipeline execution and validation.
- [x] Architecture documentation and GitHub publishing.

OrderFlow v1.0 is complete within its defined batch data engineering scope.

### Optional Future Enhancements

The following capabilities are outside the completed v1.0 scope and may be implemented in future versions or independent portfolio projects:

- Apache Kafka event streaming.
- MinIO or AWS S3 object storage.
- Business intelligence dashboards.
- Automated CI/CD.
- Cloud deployment and production monitoring.

These enhancements are not requirements for completing OrderFlow v1.0.

## 17. Current Limitations

OrderFlow is a production-style portfolio implementation that has been validated locally. It is not a production deployment.

- Airflow uses standalone mode and SQLite metadata.
- Spark runs locally with limited resources.
- The existing data is historical rather than continuously arriving.
- Loading is full refresh rather than incremental CDC.
- PostgreSQL runs on the local host.
- Docker-managed storage is local rather than distributed object storage.
- Automatic scheduled execution and failure-injection testing have not yet been performed.
- Cloud infrastructure, BI dashboards and streaming remain optional future enhancements.

The original Windows data lake is preserved separately from the Docker-generated Bronze, Silver and Gold data.

## 18. Conclusion

OrderFlow v1.0 demonstrates a complete, reproducible and successfully validated batch data engineering workflow using PySpark, Medallion Architecture, dimensional modeling, PostgreSQL, dbt, Apache Airflow and Docker.

The platform successfully processes raw e-commerce datasets through multiple validation stages and generates analytical reporting marts through a single orchestrated pipeline.

All five implementation phases are complete, with source code, architecture documentation, execution results and validation evidence maintained in this repository.

---

**Built by Dhiraj Gyawali**

**Version: 1.0 | Status: Completed | Completion date: 24 December 2026**
