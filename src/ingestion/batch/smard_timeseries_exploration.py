

'''

For selected timeseries, as an example:
timeseries=$(curl -m 60 'https://www.smard.de/app/chart_data/1223/DE/1223_DE_hour_1627855200000.json')

'''

import requests
import pandas as pd
from src.ingestion import utiltity

BASE_URL= "https://www.smard.de/app/chart_data"

# Week beginning 30 December 2024
selected_time= pd.Timestamp("2024-12-30", tz="Europe/Berlin")

filters = {
    "410": "actual_electricity_consumption",
    "411": "forecasted_electricity_consumption"
}

region= "DE"     # Germany
resolution= "hour" # hourly

target_timestamp= int(selected_time.timestamp() * 1000)

print("Available filters:", filters)
print("Number of filters:", len(filters))

for filter_id, dataset_name in filters.items():

    data_url= f"{BASE_URL}/{filter_id}/{region}/index_{resolution}.json"

    print("\nDataset: ", dataset_name)
    print("URL: ", data_url)

    response= requests.get(data_url, timeout=60)

    print("HTTP Status Code: ", response.status_code)

    response.raise_for_status() #raises HTTP Error, if one occurred

    timestamps = response.json()["timestamps"]

    eligible_timestamps= [
        ts for ts in timestamps
        if ts <= target_timestamp
    ]

    if not eligible_timestamps:
        print("No available data for: ", dataset_name)
        continue

    timestamp= max(eligible_timestamps)

    # Construct time-series URL
    data_url_ts= (
        f"{BASE_URL}/{filter_id}/{region}/"
        f"{filter_id}_{region}_{resolution}_{timestamp}.json"
    )

    print("\nDataset:", dataset_name)
    print("Selected timestamp:", timestamp)
    print("URL:", data_url_ts)

    # Retrieve time-series data
    response = requests.get(data_url_ts, timeout=60)

    print("HTTP Status Code:", response.status_code)

    response.raise_for_status()

    # Inspect the response
    data = response.json()

    print("Available filters:", filters)
    print("Number of filters:", len(filters))
    print("Response keys:", data.keys())
    print("Number of records:", len(data["series"]))
    print("First 5 records:", data["series"][:5])
    print("Last 5 records:", data["series"][-5:])

