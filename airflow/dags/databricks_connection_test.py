import os
from datetime import timedelta

from airflow.sdk import dag, task
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState


@dag(
    dag_id="databricks_connection_test",
    description="Test Airflow integration with Databricks",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["databricks", "testing"]
)
def databricks_connection_test():

    @task
    def trigger_databricks_job():

        w = WorkspaceClient()

        job_id = int(os.environ["DATABRICKS_TEST_JOB_ID"])

        print(f"Triggering Databricks job: {job_id}")

        run = w.jobs.run_now(job_id=job_id).result(
            timeout=timedelta(minutes=10)
        )

        print(f"Run ID: {run.run_id}")
        print(f"Result: {run.state.result_state}")

        if run.state.result_state != RunResultState.SUCCESS:
            raise RuntimeError("Databricks job failed")

        print("Databricks job completed successfully!")

    trigger_databricks_job()


databricks_connection_test()