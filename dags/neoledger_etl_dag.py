from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.bash import BashSensor


PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
DOCKER_PATH = "docker"

def notify_failure(context):
    task_instance = context["task_instance"]

    print("NEOLEDGER ALERT: TASK FAILED")
    print(f"DAG: {task_instance.dag_id}")
    print(f"TASK: {task_instance.task_id}")
    print(f"RUN ID: {task_instance.run_id}")
    print(f"LOG URL: {task_instance.log_url}")

with DAG(
    dag_id="neoledger_banking_etl",
    on_failure_callback=notify_failure,
    description="Run the NeoLedger banking ETL pipeline using Docker",
    start_date=pendulum.datetime(2026, 12, 27, tz="UTC"),
    schedule="0 6 * * *",
    catchup=False,
    default_args={
        "owner": "neoledger",
        "on_failure_callback": notify_failure,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["neoledger", "banking", "pyspark", "docker"],
) as dag:

    wait_for_customer_file = BashSensor(
        task_id="wait_for_customer_file",
        bash_command=f'test -f "{PROJECT_ROOT}/data/raw/customers.csv"',
        poke_interval=10,
        timeout=60,
        mode="reschedule",
    )

    run_banking_etl = BashOperator(
        task_id="run_banking_etl",
        bash_command=f"""
            set -e

            echo "Starting NeoLedger Docker ETL..."

            "{DOCKER_PATH}" run --rm \
                -v "{PROJECT_ROOT}/data:/app/data" \
                -v "{PROJECT_ROOT}/reports:/app/reports" \
                -v "{PROJECT_ROOT}/logs:/app/logs" \
                neoledger-etl:local

            echo "NeoLedger ETL completed successfully."
        """,
    )

    wait_for_customer_file >> run_banking_etl
