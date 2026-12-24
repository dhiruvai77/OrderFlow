from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="orderflow_smoke_test",
    description="Verify the OrderFlow Airflow environment",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["orderflow", "smoke-test"],
)
def orderflow_smoke_test():

    @task
    def check_runtime():
        import platform

        version = platform.python_version()

        print(f"Python version: {version}")
        return version

    @task
    def confirm_runtime(version: str):
        if not version.startswith("3.12."):
            raise RuntimeError(
                f"Unexpected Python version: {version}"
            )

        print("OrderFlow Airflow environment verified.")

    confirm_runtime(check_runtime())


orderflow_smoke_test()