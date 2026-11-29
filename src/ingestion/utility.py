
import pandas as pd

#======================================================
# Configuration
#======================================================
# Base URL:
BASE_URL= "https://www.smard.de/app/chart_data"

# Filters:
FILTERS = {
    "410": "actual_electricity_consumption",
    "411": "forecasted_electricity_consumption"
}
# Region:
REGION= "DE"     # Germany
# Resolution:
RESOLUTION= "hour" # hourly
# Timezone:
TIMEZONE= "Europe/Berlin"


#=======================================================
# Utility Function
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


