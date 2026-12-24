
# Phase 5 — Apache Airflow Orchestration

## 1. Overview

Phase 5 extends OrderFlow with a containerized orchestration
layer using Apache Airflow.

The platform automates the complete batch data engineering
workflow, starting from the raw Olist CSV datasets and ending
with validated PostgreSQL reporting marts managed by dbt.

The existing Bronze, Silver, Gold, PostgreSQL and dbt scripts
are reused without rewriting their transformation logic.

## 2. Technology Stack

| Technology | Version / Configuration |
|---|---|
| Apache Airflow | 3.4.1 |
| Python | 3.12 |
| PySpark | 4.1.2 |
| Pandas | 3.1.1 |
| OpenJDK | 21 |
| PostgreSQL | 18.7 |
| dbt Core | 1.12.8 |
| dbt PostgreSQL adapter | 1.11.0 |
| Docker Compose | Container orchestration |
| Airflow metadata | SQLite |
| Development host | Windows with WSL2 |

## 3. Architecture

```mermaid
flowchart TD
    A[Raw Olist CSV Files] --> B[Bronze Ingestion]
    B --> C[Bronze Validation]
    C --> D[Silver Transformations]
    D --> E[Silver Validation]
    E --> F[Gold Dimensions and Facts]
    F --> G[Gold Validation]
    G --> H[PostgreSQL Warehouse]
    H --> I[Warehouse Validation]
    I --> J[dbt Models and Tests]
    J --> K[Reporting Marts]
```

Apache Airflow manages task execution, dependencies,
failure handling, scheduling and monitoring throughout
the pipeline.

## 4. Implemented DAGs

| DAG | Tasks | Purpose |
|---|---:|---|
| orderflow_smoke_test | 2 | Verify Airflow execution and XCom communication |
| orderflow_warehouse_refresh | 4 | Refresh PostgreSQL and dbt using existing Gold datasets |
| orderflow_end_to_end | 21 | Execute the complete raw-to-marts pipeline |

The warehouse refresh DAG and full pipeline must not be
run simultaneously because they write to the same
PostgreSQL warehouse.

## 5. Containerization

The custom Docker image extends the official Airflow slim
image with an isolated Python virtual environment containing
the OrderFlow pipeline dependencies.

The image includes Java, PySpark, Pandas, PyArrow,
Psycopg and dbt.

Dependencies are defined in:

- requirements-phase4.txt
- requirements-phase5.txt

The Docker build context excludes local data, credentials,
Git history and the Windows virtual environment.

## 6. Storage Architecture

The original Windows data lake is preserved.

The full end-to-end pipeline generates Bronze, Silver and
Gold datasets in a separate Docker-managed volume.

| Storage | Purpose |
|---|---|
| Original Windows data lake | Existing validated datasets |
| spark-lake | Container-generated Bronze, Silver and Gold data |
| airflow-state | Airflow metadata and execution history |
| Local PostgreSQL | Analytical warehouse and reporting marts |

The raw CSV datasets are mounted as read-only.

PostgreSQL is accessed from the container through
host.docker.internal.

Credentials are loaded from the local .env file, which is
excluded from version control and Docker image builds.

## 7. Execution and Reliability

The pipeline executes tasks sequentially to conserve
resources on the development laptop.

Implemented controls include:

- Maximum one active run per DAG.
- Maximum one concurrent Airflow task.
- Explicit task dependencies.
- Failure propagation using subprocess check=True.
- A 30-minute default task execution timeout.
- One retry for PostgreSQL connectivity.
- One retry for warehouse loading.
- Manual execution by default.
- Optional environment-based cron scheduling.
- Disabled historical catchup.

The Gold warehouse load is a full refresh with an individual
transaction for each table.

## 8. Validation Results

The complete end-to-end pipeline was successfully executed
on 24 December 2026.

Run ID: full_pipeline_001

| Metric | Verified result |
|---|---:|
| Successful Airflow tasks | 21/21 |
| Bronze datasets | 9 |
| Bronze records | 1,550,922 |
| Silver datasets | 9 |
| Review records validated | 99,224 |
| Review field mismatches in Bronze validation | 0 |
| Gold models | 8 |
| Gold and warehouse records | 551,462 |
| PostgreSQL validation checks | 35/35 |
| dbt reporting models | 3 |
| dbt tests | 44/44 |
| dbt successful operations | 47/47 |

The full pipeline completed in approximately 13 minutes
and 32 seconds on the local development laptop.

Manual execution and cron timetable configuration were
verified. Automatic scheduled execution and deliberately
induced retry failures were not tested.

## 9. Execution Benchmarks

| Pipeline | Tasks | Observed duration |
|---|---:|---|
| Warehouse refresh | 4 | 1m 16s |
| Bronze | 3 | 2m 19s |
| Bronze and Silver | 9 | 5m 7s |
| Bronze, Silver and Gold | 17 | 10m 6s |
| Complete end-to-end | 21 | 13m 32s |

These are observed local execution times, not production
performance guarantees.

## 10. Airflow Screenshots

### Warehouse refresh

![Successful warehouse refresh](images/airflow/warehouse_refresh_success.png)

### End-to-end DAG graph

![OrderFlow DAG graph](images/airflow/end_to_end_graph.png)

### Successful end-to-end execution

![Successful pipeline execution](images/airflow/end_to_end_grid.png)

### dbt validation

![Successful dbt validation](images/airflow/dbt_validation_success.png)

## 11. Running Airflow

Prerequisites:

- Docker Desktop running with Linux containers.
- Nine Olist CSV datasets in data/raw/olist.
- An existing configured OrderFlow PostgreSQL database.
- A local .env file based on .env.example.

Build and start the environment from the project root:

```cmd
docker compose -f airflow\compose.yaml build
docker compose -f airflow\compose.yaml up -d
```

Access the Airflow dashboard:

http://localhost:8081

Retrieve the locally generated development password:

```cmd
docker compose -f airflow\compose.yaml exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Log in as admin.

Trigger the full pipeline:

```cmd
docker compose -f airflow\compose.yaml exec -T airflow airflow dags unpause orderflow_end_to_end
docker compose -f airflow\compose.yaml exec -T airflow airflow dags trigger orderflow_end_to_end
```

Stop the environment when it is not needed:

```cmd
docker compose -f airflow\compose.yaml stop
```

Stopping the container preserves the Docker volumes and
execution history.

## 12. Optional Scheduling

Manual execution is the default.

To enable daily scheduling, configure the local .env file:

```dotenv
ORDERFLOW_SCHEDULE="0 2 * * *"
```

This represents a daily schedule at 02:00 UTC.

Recreate the service to apply the updated environment:

```cmd
docker compose -f airflow\compose.yaml up -d --force-recreate
```

The DAG must be unpaused for scheduled execution.

A schedule requires the host computer, Docker Desktop,
Airflow and PostgreSQL to remain operational.

## 13. Current Limitations

This environment is intended for local development and
portfolio demonstration.

- Airflow runs in standalone mode with SQLite metadata.
- Spark runs locally with limited CPU and driver memory.
- Pipeline tasks are executed sequentially.
- The warehouse uses full-refresh batch loading.
- Docker-managed storage is local, not cloud object storage.
- The pipeline processes historical source datasets.
- Production deployment, distributed executors and
  centralized monitoring are future improvements.

The Airflow data volumes should not be deleted with
docker compose down -v unless a complete reset is intended.

## 14. Conclusion

Phase 5 establishes a reproducible and validated data
engineering workflow using Apache Airflow, Docker,
PySpark, PostgreSQL and dbt.

OrderFlow can now execute the entire batch pipeline
from raw CSV datasets to business reporting marts through
a single DAG.
