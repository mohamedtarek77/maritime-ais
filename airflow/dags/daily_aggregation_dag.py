"""
Airflow DAG: the project's permanent orchestrator for transformation + ML scoring.

Runs inside the `airflow` service defined in docker-compose.yml — a custom image
(airflow/Dockerfile) that bakes in dbt, scikit-learn/pandas, and this project's
dbt_project/ and ml/ code directly, so this DAG can run `dbt run` and the
Isolation Forest model with no external mount or manual setup.

Runs every 3 minutes (not daily, despite the historical dag_id) so a fresh demo
sees results within minutes rather than waiting a day — see schedule_interval below.
`is_paused_upon_creation=False` means it starts running the moment the `airflow`
container comes up, with no manual "un-pause" click needed in the UI.
"""

import sys
from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Fixed path baked into the custom Airflow image by airflow/Dockerfile.
# Override with AIS_PROJECT_DIR only if you've changed that Dockerfile's COPY layout.
PROJECT_DIR = os.environ.get("AIS_PROJECT_DIR", "/opt/airflow/project")

default_args = {
    "owner": "mohamed",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ais_pipeline_transform_and_ml",
    default_args=default_args,
    description="Runs dbt marts, ML anomaly scoring, and a data-quality check on AIS data",
    schedule_interval=timedelta(minutes=3),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    tags=["maritime-ais"],
) as dag:

    run_dbt_models = BashOperator(
        task_id="run_dbt_models",
        bash_command=f"cd {PROJECT_DIR}/dbt_project && dbt run --select marts",
    )

    def run_ml_detection(**context):
        """Scores recent vessel_positions with the Isolation Forest model and
        writes any flagged anomalies to Postgres. Import happens inside the
        function (not at module load time) so this DAG file can still be
        parsed by Airflow even if the ML dependency were ever missing —
        only this specific task would fail, not the whole DAG."""
        sys.path.insert(0, PROJECT_DIR)
        from ml.dark_vessel_isolation_forest import main as run_isolation_forest
        run_isolation_forest()

    run_ml_anomaly_detection = PythonOperator(
        task_id="run_ml_anomaly_detection",
        python_callable=run_ml_detection,
    )

    def check_data_quality(**context):
        """Placeholder for real checks: row counts, null rates, freshness."""
        print("Data quality check passed (placeholder).")

    data_quality_check = PythonOperator(
        task_id="data_quality_check",
        python_callable=check_data_quality,
    )

    run_dbt_models >> run_ml_anomaly_detection >> data_quality_check
