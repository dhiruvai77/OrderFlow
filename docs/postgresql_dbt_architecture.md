# OrderFlow — PostgreSQL and dbt Architecture

## 1. Overview

Phase 4 extends the OrderFlow data engineering pipeline by integrating PostgreSQL as a relational analytical warehouse and dbt Core as a SQL transformation, testing, and documentation framework.

The existing PySpark Bronze, Silver, and Gold pipelines remain responsible for data ingestion, cleaning, validation, and analytical transformations.

Validated Gold Parquet datasets are loaded into PostgreSQL using PyArrow and Psycopg. dbt then creates business-facing reporting models from the PostgreSQL Gold tables.

## 2. Technology Stack

| Technology | Version | Purpose |
|---|---|---|
| Python | 3.12.10 | Data pipeline development |
| PySpark | 4.1.2 | Bronze, Silver, and Gold transformations |
| PostgreSQL | 18.7 | Relational analytical warehouse |
| PyArrow | 26.0.1 | Reading Gold Parquet datasets |
| Psycopg | 3.3.10 | PostgreSQL bulk loading |
| dbt Core | 1.12.8 | SQL transformation, tests, and documentation |
| dbt-postgres | 1.11.0 | PostgreSQL adapter for dbt |

## 3. Architecture

The implemented data flow is:

```text
Olist CSV Source Data
         |
         v
Bronze Layer — PySpark / Parquet
         |
         v
Silver Layer — PySpark / Parquet
         |
         v
Gold Layer — PySpark / Parquet
         |
         v
PyArrow + Psycopg COPY
         |
         v
PostgreSQL: analytics schema
         |
         v
dbt Core SQL Models
         |
         v
PostgreSQL: marts schema
```

The Gold data lake remains the source for analytical warehouse loading. PostgreSQL does not replace the original Parquet datasets.

## 4. PostgreSQL Database Design

The PostgreSQL database is named `orderflow`.

Three application schemas have been created:

- **staging:** Reserved for future imported source tables and intermediate SQL transformations.
- **analytics:** Stores the eight validated Gold datasets.
- **marts:** Stores reporting models created by dbt.

A dedicated PostgreSQL login, `orderflow_app`, connects the Python loading scripts and dbt to the database.

The login has access to the project schemas without PostgreSQL superuser privileges.

Connection settings are stored in a local `.env` file and are excluded from Git.

## 5. Gold Analytical Tables

Eight Gold datasets are loaded into the PostgreSQL `analytics` schema.

| Table | Grain | Records |
|---|---|---:|
| dim_customer | One customer ID | 99,441 |
| dim_seller | One seller | 3,095 |
| dim_product | One product | 32,951 |
| dim_date | One calendar date | 774 |
| fct_order_items | One order item | 112,650 |
| fct_payments | One payment entry | 103,886 |
| fct_orders | One order | 99,441 |
| fct_reviews | One review–order record | 99,224 |
| **Total** | | **551,462** |

Database column types are derived from Parquet schemas. Decimal financial values are stored using PostgreSQL `NUMERIC` types to preserve precision.

Primary keys reflect the grain of each Gold dataset.

## 6. PostgreSQL Loading Pipeline

The reusable loading pipeline is implemented in:

`scripts/postgres/load_gold.py`

It performs the following operations:

1. Reads Gold Parquet datasets using PyArrow.
2. Inspects the source schema and determines PostgreSQL column types.
3. Creates analytical tables where necessary.
4. Loads records using PostgreSQL `COPY`.
5. Processes data in batches of 2,000 records.
6. Validates row counts, nonempty primary keys, and primary-key uniqueness.
7. Commits each table only after its loading validations succeed.

The implementation uses a full-refresh loading strategy.

Each table is loaded within a database transaction, allowing failed loads to be rolled back.

## 7. PostgreSQL Data Quality Validation

The warehouse validation script is located at:

`scripts/postgres/validate_warehouse.py`

It performs 35 automated checks across five categories:

| Category | Checks |
|---|---:|
| Table row counts | 8 |
| Foreign-key relationships | 13 |
| Financial consistency | 8 |
| Order reconciliation | 3 |
| Review distributions | 3 |
| **Total** | **35** |

All 35 checks passed during Phase 4 implementation.

Selected validated financial measurements include:

- Merchandise value: R$13,591,643.70
- Freight value: R$2,251,909.54
- Listed order-item value: R$15,843,553.24
- Total payment value: R$16,008,872.12

Payment amounts and listed order-item amounts are different measures and are not assumed to be interchangeable.

## 8. dbt Project Design

The dbt project is located at:

`dbt/orderflow/`

Its configuration includes:

- `dbt_project.yml` — project configuration.
- `profiles.yml` — database connection configuration using environment variables.
- `models/sources.yml` — registered Gold source tables.
- `models/marts/` — reporting SQL models and documentation.
- `tests/` — SQL-based business-rule validation tests.

All eight PostgreSQL Gold tables are registered as dbt sources.

The dbt target schema is `marts`.

## 9. Reporting Models

Three business-facing dbt views have been implemented.

### 9.1 mart_monthly_sales

Sources: `analytics.fct_order_items`, `analytics.dim_date`

Grain: One row per purchase year-month.

Metrics include:

- Distinct orders.
- Order-item counts.
- Merchandise value.
- Freight value.
- Total listed value.
- Average listed value per order.

The mart contains 24 monthly records.

### 9.2 mart_payment_methods

Source: `analytics.fct_payments`

Grain: One row per payment method.

Metrics include:

- Payment entries.
- Distinct orders.
- Total payment value.
- Average payment value.
- Average installments.
- Payment value percentage share.

The mart contains five payment-method categories.

### 9.3 mart_delivery_performance

Sources: `analytics.fct_orders`, `analytics.dim_date`

Grain: One row per purchase year-month with eligible deliveries.

Metrics include:

- Eligible orders.
- Late orders.
- On-time orders.
- Unknown late-delivery status.
- Average delivery duration.
- Late-delivery percentage.

Delivery calculations use the previously implemented `is_delivery_metric_eligible` quality flag.

Validated totals include 96,447 eligible orders and 6,534 late deliveries.

The mart contains 23 monthly records.

## 10. dbt Data Quality Testing

dbt executes 44 tests across the Gold sources and reporting marts.

| Category | Tests |
|---|---:|
| Gold source column tests | 16 |
| Monthly sales model tests | 10 |
| Payment methods model tests | 7 |
| Delivery performance model tests | 8 |
| Business-rule reconciliation tests | 3 |
| **Total** | **44** |

The test suite includes:

- Not-null tests.
- Unique-value tests.
- Financial reconciliation tests.
- Payment aggregation reconciliation.
- Delivery classification and aggregation checks.

All 44 dbt tests passed without warnings or failures.

## 11. Documentation and Lineage

dbt documentation is generated using `dbt docs generate`.

The generated artifacts include:

- `manifest.json`
- `catalog.json`
- `index.html`

dbt lineage is established through `source()` references in reporting models and `ref()` references in business-rule tests.

Generated dbt artifacts and logs are excluded from Git.

## 12. Reproducibility

All commands are executed from Windows CMD with the project's Python virtual environment activated.

### Load Gold tables

```cmd
python scripts\postgres\load_gold.py --tables dim_customer dim_seller dim_product dim_date fct_order_items fct_payments fct_orders fct_reviews
```

### Validate PostgreSQL warehouse

```cmd
python scripts\postgres\validate_warehouse.py
```

### Verify dbt connection

```cmd
dbt debug --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

### Build reporting models and execute tests

```cmd
dbt build --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

### Generate dbt documentation

```cmd
dbt docs generate --project-dir dbt\orderflow --profiles-dir dbt\orderflow
```

### Serve documentation locally

```cmd
dbt docs serve --project-dir dbt\orderflow --profiles-dir dbt\orderflow --port 8080
```

These commands assume that PostgreSQL is running, the project schemas and application role have been created, the Gold Parquet files are available locally, and valid database connection variables are configured.

## 13. Implementation Considerations

The initial warehouse contains historical Olist e-commerce data and uses full-refresh loading rather than incremental change-data capture.

The loading pipeline validates primary keys and record counts, while the separate validation scripts verify selected business and relational invariants.

The three dbt reporting models use PostgreSQL views.

Future enhancements may include incremental data loading, stronger database-level foreign-key enforcement, automated orchestration, CI/CD validation, and BI dashboard integration.

## 14. Phase 4 Outcome

Phase 4 has established a working analytical warehouse with:

- Eight PostgreSQL Gold tables.
- 551,462 transferred records.
- 35 successful Python warehouse validations.
- Three dbt reporting models.
- 44 successful dbt data quality tests.
- Generated dbt documentation and lineage metadata.

The resulting architecture separates data engineering transformations, relational warehouse storage, and business-facing SQL reporting into distinct, maintainable components.
