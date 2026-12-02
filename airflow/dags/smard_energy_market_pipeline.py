import os
import sys
import subprocess
from datetime import timedelta

from airflow.sdk import dag, task

from src.ingestion import utility as ut
from src.staging.databricks.auth import get_databricks_client
from databricks.sdk.service.jobs import RunResultState

import pendulum

PROJECT_ROOT = "/opt/energy_pipeline"


# ==========================================================
# Execute existing Python modules
# ==========================================================

def run_python_module(module_name, reporting_date=None):

    print(f"Executing module: {module_name}")

    # Retain existing environment variables
    env = os.environ.copy()

    if reporting_date is not None:

        env["SMARD_END_DATE"] = reporting_date

        print("Reporting end date:", reporting_date)

    subprocess.run(
        [sys.executable, "-u", "-m", module_name],
        cwd=PROJECT_ROOT,
        env=env,
        check=True
    )

    print(f"Module completed: {module_name}")


# ==========================================================
# Airflow DAG
# ==========================================================

@dag(
    dag_id="smard_energy_market_pipeline",
    description="Incremental SMARD energy market pipeline",

     start_date=pendulum.datetime(
        2026, 12, 2,
        tz="Europe/Berlin"
    ),

    schedule="0 8 * * 1",  # every Monday at 8 AM

    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["smard", "energy", "batch", "databricks"]
)
def smard_energy_market_pipeline():

    @task
    def determine_reporting_date():

        _, end_date, refresh_start_date = (
            ut.get_reporting_dates()
        )

        reporting_date = end_date.isoformat()

        print("Reporting end date:", reporting_date)
        print("Refresh start date:", refresh_start_date)

        return reporting_date


    @task
    def extract_smard(reporting_date):

        run_python_module(
            "src.ingestion.batch.smard_timeseries_exploration",
            reporting_date
        )


    @task
    def upload_to_databricks(reporting_date):

        run_python_module(
            "src.staging.databricks.bulk_upload_smard",
            reporting_date
        )


    @task
    def validate_staging():

        run_python_module(
            "src.staging.databricks.validate_staging"
        )


    @task
    def run_medallion_pipeline(reporting_date):

        client = get_databricks_client()

        job_id = int(os.environ["DATABRICKS_JOB_ID"])

        print(f"Triggering Databricks job: {job_id}")
        print("Reporting end date:", reporting_date)

        run = client.jobs.run_now(
            job_id=job_id,
            job_parameters={
                "reporting_end_date": reporting_date
            }
        ).result(
            timeout=timedelta(minutes=30)
        )

        print(f"Databricks Run ID: {run.run_id}")
        print(f"Result: {run.state.result_state}")

        if run.state.result_state != RunResultState.SUCCESS:

            raise RuntimeError(
                "Databricks Medallion pipeline failed"
            )

        print("Medallion pipeline completed successfully!")


    # ======================================================
    # Task dependencies
    # ======================================================

    reporting_date = determine_reporting_date()

    extraction = extract_smard(reporting_date)

    upload = upload_to_databricks(reporting_date)

    validation = validate_staging()

    transformation = run_medallion_pipeline(reporting_date)

    extraction >> upload >> validation >> transformation


smard_energy_market_pipeline()