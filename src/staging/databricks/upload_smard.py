#from databricks.sdk import WorkspaceClient

from src.staging.databricks.auth import get_databricks_client
from src.ingestion import utility as ut
from databricks.sdk.errors import AlreadyExists

# Establish Databricks connection
#client = WorkspaceClient(
#    profile="energy_pipeline"
#)


client = get_databricks_client()

# Define local source path
local_file = (
    ut.RAW_DIR
    / "DE"
    / "actual_electricity_consumption"
    / "410_DE_hour_1640559600000.json"
)

# Define Databricks destination path
VOLUME_PATH = "/Volumes/energy_market/raw/smard_files"

remote_dir = (
    f"{VOLUME_PATH}/DE/actual_electricity_consumption"
)

remote_file = f"{remote_dir}/{local_file.name}"

# Validate local file existence
if not local_file.is_file():
    raise FileNotFoundError(local_file)

# Create directory in Databricks Volume
client.files.create_directory(remote_dir)

try:
    # Upload JSON file
    client.files.upload_from(
        remote_file,
        str(local_file),
        overwrite=False
    )

    print("Upload successful!")

except AlreadyExists:
    print("The file being created already exists", local_file)


print("Local file:", local_file)
print("Remote file:", remote_file)
# Retrieve remote file metadata
metadata = client.files.get_metadata(remote_file)

# Compare local and remote file sizes
local_size = local_file.stat().st_size
remote_size = metadata.content_length

print("\nFile validation:")
print("Local file size:", local_size, "bytes")
print("Remote file size:", remote_size, "bytes")

assert local_size == remote_size, "File size mismatch!"

print("File size validation passed!")