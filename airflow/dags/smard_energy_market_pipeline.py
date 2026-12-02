import os
import sys
import subprocess
from datetime import timedelta

from airflow.sdk import dag, task
from src.staging.databricks.auth import get_databricks_client
from databricks.sdk.service.jobs import RunResultState


PROJECT_ROOT = "/opt/energy_pipeline"


def run_python_module(module_name):

    print(f"Executing module: {module_name}")

    subprocess.run(
        [sys.executable, "-u", "-m", module_name],
        cwd=PROJECT_ROOT,
        check=True
    )

    print(f"Module completed: {module_name}")


@dag(
    dag_id="smard_energy_market_pipeline",
    description="End-to-end SMARD energy market data pipeline",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["smard", "energy", "batch", "databricks"]
)
def smard_energy_market_pipeline():

    @task
    def extract_smard():

        run_python_module(
            "src.ingestion.batch.smard_timeseries_exploration"
        )

    @task
    def upload_to_databricks():

        run_python_module(
            "src.staging.databricks.bulk_upload_smard"
        )

    @task
    def validate_staging():

        run_python_module(
            "src.staging.databricks.validate_staging"
        )

    @task
    def run_medallion_pipeline():

        client = get_databricks_client()

        job_id = int(os.environ["DATABRICKS_JOB_ID"])

        print(f"Triggering Databricks job: {job_id}")

        run = client.jobs.run_now(
            job_id=job_id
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


    # Define task dependencies

    extraction = extract_smard()

    upload = upload_to_databricks()

    validation = validate_staging()

    transformation = run_medallion_pipeline()

    extraction >> upload >> validation >> transformation


smard_energy_market_pipeline()