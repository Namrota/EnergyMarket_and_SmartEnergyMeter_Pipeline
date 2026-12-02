#from databricks.sdk import WorkspaceClient

from src.staging.databricks.auth import get_databricks_client
from src.ingestion import utility as ut

#client = WorkspaceClient(
#    profile="energy_pipeline"
#)

client = get_databricks_client()

LOCAL_DIR = ut.RAW_DIR / "DE"
VOLUME_PATH = "/Volumes/energy_market/raw/smard_files/DE"

total_local = 0
total_remote = 0

for dataset_name in ut.FILTERS.values():

    local_dir = LOCAL_DIR / dataset_name
    remote_dir = f"{VOLUME_PATH}/{dataset_name}"

    # Retrieve local filenames
    local_files = {
        file.name
        for file in local_dir.glob("*.json")
        if file.is_file()
    }

    # Retrieve remote filenames
    remote_files = {
        item.name
        for item in client.files.list_directory_contents(remote_dir)
        if not item.is_directory
        and item.name.endswith(".json")
    }

    # Identify missing and unexpected files
    missing_files = local_files - remote_files
    unexpected_files = remote_files - local_files

    total_local += len(local_files)
    total_remote += len(remote_files)

    print("\nDataset:", dataset_name)
    print("Local files:", len(local_files))
    print("Remote files:", len(remote_files))
    print("Missing files:", len(missing_files))
    print("Unexpected files:", len(unexpected_files))

    if missing_files or unexpected_files:
        raise ValueError(
            f"Inventory mismatch in {dataset_name}"
        )

    print("Reconciliation passed!")

print("\n" + "=" * 60)
print("FINAL RECONCILIATION SUMMARY")
print("=" * 60)

print("Total local files:", total_local)
print("Total remote files:", total_remote)
print("All dataset inventories match!")