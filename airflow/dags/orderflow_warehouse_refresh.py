import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task


# ==========================================
# 1. PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path("/opt/orderflow")

PYTHON = "/home/airflow/orderflow-venv/bin/python"
DBT = "/home/airflow/orderflow-venv/bin/dbt"

POSTGRES_DIR = PROJECT_ROOT / "scripts" / "postgres"
DBT_PROJECT = PROJECT_ROOT / "dbt" / "orderflow"

GOLD_TABLES = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fct_order_items",
    "fct_payments",
    "fct_orders",
    "fct_reviews",
]


# ==========================================
# 2. COMMAND EXECUTION
# ==========================================

def run_command(command: list[str]) -> None:
    subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        check=True,
    )


# ==========================================
# 3. WAREHOUSE REFRESH DAG
# ==========================================

@dag(
    dag_id="orderflow_warehouse_refresh",
    description="Load Gold data, validate PostgreSQL and build dbt marts",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["orderflow", "postgresql", "dbt"],
)
def orderflow_warehouse_refresh():

    @task(
        retries=1,
        retry_delay=timedelta(seconds=30),
    )
    def check_postgres():
        run_command([
            PYTHON,
            "-u",
            str(POSTGRES_DIR / "test_connection.py"),
        ])

    @task(execution_timeout=timedelta(minutes=30))
    def load_gold():
        run_command([
            PYTHON,
            "-u",
            str(POSTGRES_DIR / "load_gold.py"),
            "--tables",
            *GOLD_TABLES,
        ])

    @task
    def validate_warehouse():
        run_command([
            PYTHON,
            "-u",
            str(POSTGRES_DIR / "validate_warehouse.py"),
        ])

    @task
    def build_dbt_marts():
        run_command([
            DBT,
            "build",
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(DBT_PROJECT),
            "--threads",
            "1",
        ])

    # Task dependencies
    check_postgres() >> load_gold() >> validate_warehouse() >> build_dbt_marts()


orderflow_warehouse_refresh()