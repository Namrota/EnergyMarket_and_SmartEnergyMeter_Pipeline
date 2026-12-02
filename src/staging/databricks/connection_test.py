#from databricks.sdk import WorkspaceClient

# Initialize Databricks connection
#client = WorkspaceClient(
#    profile="energy_pipeline"
#)

from src.staging.databricks.auth import get_databricks_client

client = get_databricks_client()

# Verify authenticated user
user = client.current_user.me()

print("Databricks connection successful!")
print("Authenticated user:", user.user_name)

# List available catalogs
print("\nAvailable catalogs:")

for catalog in client.catalogs.list():
    print(catalog.name)

# Verify access to raw storage
volume_path = "/Volumes/energy_market/raw/smard_files"

print("\nVolume contents:")

for item in client.files.list_directory_contents(volume_path):
    print(item.path)