

'''

For selected timeseries, as an example:
timeseries=$(curl -m 60 'https://www.smard.de/app/chart_data/1223/DE/1223_DE_hour_1627855200000.json')

'''

import requests
from pprint import pprint
from src.ingestion import utility as ut

# ==========================================================================
# Select extraction date:
start_date= "2021-12-27"
end_date= "2026-11-27"

start_ts= ut.to_unix_timestamp(start_date)
end_ts= ut.to_unix_timestamp(end_date)

print(f"Available filters: {ut.FILTERS}")

# ========================================================================

for filter_id, dataset_name in ut.FILTERS.items():
    print("\n" + "=" * 60)
    print("Dataset:", dataset_name)
    print("=" * 60)

    # Retrieve available timestamps
    index_url= ut.build_index_url(filter_id,ut.REGION, ut.RESOLUTION)
    response= ut.fetch_with_retry(index_url)
    #response= requests.get(index_url, timeout=60)
    #response.raise_for_status() #raises HTTP Error, if one occurred

    # Extract timestamps
    timestamps = response.json()["timestamps"]
    selected_timestamps= ut.select_timestamp(timestamps, start_ts, end_ts)
    # handling empty timestamp file:
    if not selected_timestamps:
        print("No available data for:", dataset_name)
        continue

    print("Number of selected chunks:", len(selected_timestamps))
    total_records= 0

    # looping through the timestamps
    for timestamp in selected_timestamps:
        # create the file_path first, to save the raw JSON
        file_path= ut.create_raw_json(filter_id, dataset_name, ut.REGION, ut.RESOLUTION, timestamp)
        # Verify if the file path already exists:
        if file_path.exists():
            print("File already exists. Skipping extraction.")
            continue
        # Construct time-series URL
        data_url_ts= ut.build_timeseries_url(filter_id, ut.REGION, ut.RESOLUTION, timestamp)
        # Retrieve data
        response=ut.fetch_with_retry(data_url_ts)
        #response= requests.get(data_url_ts, timeout= 60)
        #response.raise_for_status()
        data= response.json()
        record_count = len(data["series"])
        total_records += record_count
        # Save raw JSON
        ut.save_raw_json(file_path, response.content)
        print("Chunk:", timestamp)
        print("Records:", record_count)
        print("Saved to:", file_path)

    print("\nTotal records:", total_records)

