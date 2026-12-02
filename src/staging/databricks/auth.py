import os
from databricks.sdk import WorkspaceClient


def get_databricks_client():

    if os.getenv("DATABRICKS_TOKEN"):
        return WorkspaceClient()

    return WorkspaceClient(
        profile="energy_pipeline"
    )