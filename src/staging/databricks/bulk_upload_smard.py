#from databricks.sdk import WorkspaceClient

from src.staging.databricks.auth import get_databricks_client
# Exception class provided by Databricks SDK
from databricks.sdk.errors import AlreadyExists
from src.ingestion import utility as ut


# Establish Databricks connection
'''
Creating an Instance of the class WorkspaceClient and assigning it to the client variable
"energy_pipeline" -> previosly as given in --profile during the OAuth:
databricks auth login --host "YOUR_WORKSPACE_URL" --profile energy_pipeline

From this point onwards, client can interact with Databricks

'''
#client = WorkspaceClient(
#    profile="energy_pipeline"
#)


client = get_databricks_client()

# Define source and destination
LOCAL_DIR = ut.RAW_DIR / "DE"
# Databricks destination
VOLUME_PATH = "/Volumes/energy_market/raw/smard_files/DE"

# Initialize counters to validate the processing of data in the pipeline
total_uploaded = 0
total_skipped = 0
total_validated = 0

# Validate local source directory
'''
is_dir() method verifies whether the specified path points to an existing directory.
To implement fail-fast behaviour, that is, instead of performing no potential uploads and report a misleading result,
the pipeline should indicate if there is something wrong.

'''
if not LOCAL_DIR.is_dir():
    raise FileNotFoundError(LOCAL_DIR)

# Iterate through datasets
for filter_id, dataset_name in ut.FILTERS.items():
    # Dynamically generating datasets depending on the current iteration
    local_dir = LOCAL_DIR / dataset_name
    remote_dir = f"{VOLUME_PATH}/{dataset_name}"

    print("\n" + "=" * 60)
    print("Dataset:", dataset_name)
    print("=" * 60)

    # ============================ Discovering local JSON files=================================
    '''
    This section is responsible for discovering all the files that need to be uploaded to remote directory
    '''

    if not local_dir.is_dir():
        raise FileNotFoundError(local_dir)

    local_files = sorted(local_dir.glob("*.json"))

    '''
     Another fail-fast decision: a dataset that was expected to contain historical files should not
     silently be processed as an empty dataset.
    '''
    if not local_files:
        raise ValueError(f"No JSON files found: {local_dir}")

    print("Local files:", len(local_files))
    # ===============================================================
    # Create remote directory
    client.files.create_directory(remote_dir)

    # ========================== Retrieve existing remote file inventory ======================
    '''
    client.files.list_directory_contents(remote_dir) : retrieves information about the entries within a Databricks Volume directory

    item.name:: name of the .json file uploaded in Databricks
    item.file_size:: returns the file size
    item.is_directory:: exclude the directories, that is retrieve information about only the files, not sub-directories for a
    specified remote path

    '''
    remote_files = {
        item.name: item.file_size
        for item in client.files.list_directory_contents(remote_dir)
        if not item.is_directory
    }

    print("Existing remote files:", len(remote_files))

    # ========================= Iterate through local files  ===============================
    '''
    This loop processes the individual files belongin to each dataset
    local_file.name -> Path attribute to get only the file name rather than the entire path
    stat() :: retrieves filesystem metadata about the local file
              The returned object contains attributes such as:
              - st_size -> file size in bytes
              - st_mtime -> last moidification tmestamp
              - st_atime -> last access timestamp
              - st_mode -> file type and permission information
    '''
    for local_file in local_files:

        remote_file = f"{remote_dir}/{local_file.name}"
        local_size = local_file.stat().st_size

        # Check if file already exists remotely
        if local_file.name in remote_files:

            remote_size = remote_files[local_file.name]

            print("Skipped:", local_file.name)
            total_skipped += 1

        else:

            try:
                client.files.upload_from(
                    remote_file,
                    str(local_file),
                    overwrite=False
                )

                print("Uploaded:", local_file.name)
                total_uploaded += 1

            except AlreadyExists:
                print("Skipped:", local_file.name)
                total_skipped += 1

            # Retrieve remote file size
            metadata = client.files.get_metadata(remote_file)
            remote_size = metadata.content_length

        # Validate file size
        if local_size != remote_size:
            raise ValueError(
                f"File size mismatch: {local_file.name}. "
                f"Local: {local_size}, Remote: {remote_size}"
            )

        total_validated += 1

    print("Dataset validation completed:", dataset_name)

# Final summary
print("\n" + "=" * 60)
print("BULK UPLOAD SUMMARY")
print("=" * 60)

print("Total uploaded:", total_uploaded)
print("Total skipped:", total_skipped)
print("Total validated:", total_validated)