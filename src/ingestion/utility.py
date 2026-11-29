
import pandas as pd
from pathlib import Path
import requests
import time

#======================================================
# Configuration
#======================================================
# Base URL:
BASE_URL= "https://www.smard.de/app/chart_data"

# Filters:
FILTERS = {
    # Electricity Consumption: actual and forecasted
    "410": "actual_electricity_consumption",
    "411": "forecasted_electricity_consumption",
    "4359": "electricity_residual_load",
    # renewable energy generation
    "4066": "electricity_generation_biomass",
    "4067": "electricity_generation_onshore_wind",
    "4068": "electricity_generation_photovoltaics",
    "1225": "electricity_generation_offshore_wind",
    "1226": "electricity_generation_hydropower",
    "1228": "electricity_generation_other_renewables",
    # conventional electricity generation
    "1223": "electricity_generation_lignite",
    "4069": "electricity_generation_hard_coal",
    "4071": "electricity_generation_natural_gas",
    "1224": "electricity_generation_nuclear_energy",
    "1227": "electricity_generation_other_conventional",
    # energy storage
    "4387": "pumped_storage_electricity_consumption",
    "4070": "electricity_generation_pumped_storage",
    # wholesale electricity prices
    "254": "market_price_france",
    "255": "market_price_italy_north",
    "4169": "market_price_germany_luxembourg",
    "256": "market_price_netherlands"
}
# Region:
REGION= "DE"     # Germany
# Resolution:
RESOLUTION= "hour" # hourly
# Timezone:
TIMEZONE= "Europe/Berlin"
# Path for raw JSON
PROJECT_ROOT= Path(__file__).resolve().parents[2]
RAW_DIR= PROJECT_ROOT/"data"/"raw"/"smard"

#=======================================================
# Utility Functions
#=======================================================

# Converts a date into Unix milliseconds
def to_unix_timestamp(selected_date):
    selected_time = pd.Timestamp(
        selected_date,
        tz=TIMEZONE
    )

    return int(selected_time.timestamp() * 1000)


# Construct timestamp index URL
def build_index_url(filter_id, region, resolution):
    return (
        f"{BASE_URL}/{filter_id}/{region}/"
        f"index_{resolution}.json"
    )

# Select the appropriate available timestamp
def select_timestamp(timestamps, start_timestamp, end_timestamp):
    # Find the chunk containing the start date
    eligible_timestamps = [
        ts for ts in timestamps
        if ts <= start_timestamp
    ]

    first_chunk = max(
        eligible_timestamps,
        default=start_timestamp
    )

    # Select all chunks withing the extraction period
    selected_timestamp= [
        ts for ts in timestamps
        if first_chunk <= ts < end_timestamp
    ]

    return sorted(selected_timestamp)

# Construct time-series URL
def build_timeseries_url(filter_id, region, resolution, timestamp):

    return (
        f"{BASE_URL}/{filter_id}/{region}/"
        f"{filter_id}_{region}_{resolution}_{timestamp}.json"
    )

# Save raw json batch data
'''
save_raw_json file extracts data from the SMARD API ans stores it in a raw JSON format. Since
SMARD returns raw historical data in chunks, that is, weekly basis 168 records (in my case, since I chose resolution
`hour`)
Parameters::
-  response: HTTP response object
- filter_id: "410"/ "411" (as described in SMARD API documentation)
- dataset_name: "actual/forecasted_electricity_consumption"
- region: "DE"
- resolution: "hour"
- timestamp: as extracted from the API polling

Added and Updated:
Separated the initial save_raw_json function into two, one creates a file path ready for the content to
be saved as a raw JSON file.

This is to introduce the concept of `restartability:: to resume the ingestion process from an interrupted
process without repeating successfully completed work`

'''
def create_raw_json(filter_id, dataset_name, region, resolution, timestamp):
    # Create a dataset directory dynamically
    dataset_dir= RAW_DIR/region/dataset_name
    # parents= True :: creates any missing directories
    # exists_ok= True :: does not raise an error if the directory already exists
    dataset_dir.mkdir(parents= True, exist_ok= True)
    # Construct file name: each weekly chunk receives a deterministic filename
    file_name= (f"{filter_id}_{region}_{resolution}_{timestamp}.json")
    # Construct the file path
    file_path= dataset_dir/file_name
    return file_path

def save_raw_json(file_path, content:bytes):
    file_path.write_bytes(content)
    return file_path

'''
adding retry mechanism function to handle the ERROR

requests.exceptions.ConnectTimeout:

Connection to www.smard.de timed out.
(connect timeout=60)

Params::
- url: api endpoint (required)
- max_attempts: 3
- timeout: 60 (configured connection and read timeout in seconds)

'''

def fetch_with_retry(url, max_attempts=3, timeout=60):

    for attempt in range(1, max_attempts + 1):

        try:
            # Attempt to retrieve data from the API
            response = requests.get(url, timeout=timeout)

            # Check for HTTP errors
            response.raise_for_status()

            # Return successful response
            return response

        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout
        ) as error:

            print(f"Attempt {attempt}/{max_attempts} failed.")
            print("Error:", error)

            # Stop if all attempts have failed
            if attempt == max_attempts:
                raise

            # Calculate exponential backoff
            wait_time = 2 ** attempt

            print(f"Retrying in {wait_time} seconds...")

            time.sleep(wait_time)
