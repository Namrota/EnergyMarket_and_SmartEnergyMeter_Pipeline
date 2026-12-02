#from databricks.sdk import WorkspaceClient

from src.staging.databricks.auth import get_databricks_client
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

# ==========================================================
# Configuration
# ==========================================================

client = get_databricks_client()

LOCAL_DIR = ut.RAW_DIR / ut.REGION

VOLUME_PATH = (
    f"/Volumes/energy_market/raw/smard_files/{ut.REGION}"
)
_, end_date, refresh_start_date = (
    ut.get_reporting_dates()
)

refresh_ts = ut.to_unix_timestamp(
    refresh_start_date.isoformat()
)

print("Reporting end date:", end_date)
print("Refresh start date:", refresh_start_date)


# ==========================================================
# Counters
# ==========================================================

total_uploaded = 0
total_updated = 0
total_skipped = 0
total_validated = 0


# ==========================================================
# Incremental staging
# ==========================================================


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

    print("Local files:", len(local_files))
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

        # Extract weekly chunk timestamp from filename
        chunk_timestamp = int(
            local_file.stem.rsplit("_", 1)[-1]
        )

        is_recent_chunk = (
            chunk_timestamp >= refresh_ts
        )

        # --------------------------------------------------
        # CASE 1: New remote file
        # --------------------------------------------------

        if local_file.name not in remote_files:
            client.files.upload_from(
                remote_file,
                str(local_file),
                overwrite=False
            )

            total_uploaded += 1

            print("Uploaded:", local_file.name)

            remote_size = client.files.get_metadata(
                remote_file
            ).content_length


        # --------------------------------------------------
        # CASE 2: Existing recent file
        # --------------------------------------------------

        elif is_recent_chunk:

            local_content = local_file.read_bytes()

            response = client.files.download(remote_file)

            with response.contents as stream:

                remote_content = stream.read()

            # Revised recent file: compare local and remote contents
            if local_content != remote_content:

                client.files.upload_from(
                    remote_file,
                    str(local_file),
                    overwrite=True
                )

                total_updated += 1

                print("Updated:", local_file.name)

                remote_size = client.files.get_metadata(
                    remote_file
                ).content_length
            # Unchanged recent file: skip upload and report
            else:
                total_skipped += 1

                remote_size = len(remote_content)

                print("Unchanged:", local_file.name)

        #--------------------------------------------------
        # CASE 3: Existing historical file
        #--------------------------------------------------
        else:
            remote_size = remote_files[local_file.name]
            total_skipped += 1

        # Validate file size
        if local_size != remote_size:
            raise ValueError(
                f"File size mismatch: {local_file.name}. "
                f"Local: {local_size}, Remote: {remote_size}"
            )

        total_validated += 1

    print("Dataset validation completed:", dataset_name)

# ------------------------------
# Final summary
# -----------------------------
print("\n" + "=" * 60)
print("BULK UPLOAD SUMMARY")
print("=" * 60)

print("Total uploaded:", total_uploaded)
print("Total updated:", total_updated)
print("Total skipped:", total_skipped)
print("Total validated:", total_validated)

assert total_validated == (
    total_uploaded
    + total_updated
    + total_skipped
), "File count reconciliation failed!"