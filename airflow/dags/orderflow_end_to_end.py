
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task


# ==========================================
# 1. PROJECT CONFIGURATION
# ==========================================

SPARK_ROOT = Path("/opt/orderflow-spark")
SCRIPTS = SPARK_ROOT / "scripts"

PYTHON = "/home/airflow/orderflow-venv/bin/python"
DBT = "/home/airflow/orderflow-venv/bin/dbt"

DBT_PROJECT = Path("/opt/orderflow/dbt/orderflow")

# Manual execution by default.
# Set ORDERFLOW_SCHEDULE to enable cron scheduling.
PIPELINE_SCHEDULE = os.getenv("ORDERFLOW_SCHEDULE") or None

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
# 2. REUSABLE SCRIPT EXECUTION
# ==========================================

def run_spark_script(script_name: str) -> None:

    subprocess.run(
        [
            PYTHON,
            "-u",
            str(SCRIPTS / script_name),
        ],
        cwd=SPARK_ROOT,
        check=True,
    )


def run_warehouse_script(script_name: str, *args: str) -> None:

    subprocess.run(
        [
            PYTHON,
            "-u",
            str(SCRIPTS / "postgres" / script_name),
            *args,
        ],
        cwd=SPARK_ROOT,
        check=True,
    )


# ==========================================
# 3. ORDERFLOW END-TO-END DAG
# ==========================================

@dag(
    dag_id="orderflow_end_to_end",
    description="OrderFlow end-to-end data engineering pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=PIPELINE_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "execution_timeout": timedelta(minutes=30),
        "retries": 0,
    },
    tags=["orderflow", "pyspark", "postgresql", "dbt", "end-to-end"],
)
def orderflow_end_to_end():

    # ======================================
    # 4. BRONZE LAYER
    # ======================================

    @task
    def ingest_bronze():
        run_spark_script("ingest_all.py")

    @task
    def validate_bronze():
        run_spark_script("validate_bronze.py")

    @task
    def validate_reviews():
        run_spark_script("validate_reviews_full.py")


    # ======================================
    # 5. SILVER LAYER
    # ======================================

    @task
    def transform_orders():
        run_spark_script("silver/transform_orders.py")

    @task
    def transform_dimensions():
        run_spark_script("silver/transform_dimensions.py")

    @task
    def transform_transactions():
        run_spark_script("silver/transform_transactions.py")

    @task
    def transform_reviews():
        run_spark_script("silver/transform_reviews.py")

    @task
    def transform_reference_data():
        run_spark_script("silver/transform_reference_data.py")

    @task
    def validate_silver():
        run_spark_script("silver/validate_silver.py")


    # ======================================
    # 6. GOLD LAYER
    # ======================================

    @task
    def build_dimensions():
        run_spark_script("gold/build_dimensions.py")

    @task
    def build_product():
        run_spark_script("gold/build_product.py")

    @task
    def build_date():
        run_spark_script("gold/build_date.py")

    @task
    def build_order_items():
        run_spark_script("gold/build_order_items.py")

    @task
    def build_payments():
        run_spark_script("gold/build_payments.py")

    @task
    def build_orders():
        run_spark_script("gold/build_orders.py")

    @task
    def build_reviews():
        run_spark_script("gold/build_reviews.py")

    @task
    def validate_gold():
        run_spark_script("gold/validate_gold.py")


    # ======================================
    # 7. POSTGRESQL WAREHOUSE
    # ======================================

    @task(
        retries=1,
        retry_delay=timedelta(seconds=30),
    )
    def check_postgres():
        run_warehouse_script("test_connection.py")

    @task(
        retries=1,
        retry_delay=timedelta(minutes=1),
    )
    def load_gold():
        run_warehouse_script(
            "load_gold.py",
            "--tables",
            *GOLD_TABLES,
        )

    @task
    def validate_warehouse():
        run_warehouse_script("validate_warehouse.py")


    # ======================================
    # 8. DBT TRANSFORMATION AND TESTING
    # ======================================

    @task
    def build_dbt_marts():

        subprocess.run(
            [
                DBT,
                "build",
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(DBT_PROJECT),
                "--threads",
                "1",
            ],
            cwd=DBT_PROJECT,
            check=True,
        )


    # ======================================
    # 9. END-TO-END TASK DEPENDENCIES
    # ======================================

    (
        ingest_bronze()
        >> validate_bronze()
        >> validate_reviews()
        >> transform_orders()
        >> transform_dimensions()
        >> transform_transactions()
        >> transform_reviews()
        >> transform_reference_data()
        >> validate_silver()
        >> build_dimensions()
        >> build_product()
        >> build_date()
        >> build_order_items()
        >> build_payments()
        >> build_orders()
        >> build_reviews()
        >> validate_gold()
        >> check_postgres()
        >> load_gold()
        >> validate_warehouse()
        >> build_dbt_marts()
    )


# ==========================================
# 10. REGISTER DAG
# ==========================================

orderflow_end_to_end()
