

'''

For selected timeseries, as an example:
timeseries=$(curl -m 60 'https://www.smard.de/app/chart_data/1223/DE/1223_DE_hour_1627855200000.json')

'''

from src.ingestion import utility as ut
from datetime import timedelta

# ==========================================================================
# Select extraction date:
#start_date= "2021-12-27"
#end_date= "2026-11-27"

#start_ts= ut.to_unix_timestamp(start_date)
#end_ts= ut.to_unix_timestamp(end_date)

print(f"Available filters: {ut.FILTERS}")


# =========== Incremental Loading of SMARD timeseries data from the API and saving to local directory ===========

# ==========================================================
# Extraction configuration
# ==========================================================

start_date, end_date, refresh_start_date = (
    ut.get_reporting_dates()
)

start_ts = ut.to_unix_timestamp(start_date.isoformat())

# Exclusive upper boundary
end_ts = ut.to_unix_timestamp(
    (end_date + timedelta(days=1)).isoformat()
)

refresh_ts = ut.to_unix_timestamp(
    refresh_start_date.isoformat()
)

print("Historical start date:", start_date)
print("Reporting end date:", end_date)
print("Refresh start date:", refresh_start_date)

# ========================================================================

# ==========================================================
# Initialize pipeline counters
# ==========================================================

total_new = 0
total_updated = 0
total_unchanged = 0
total_skipped = 0

# ==========================================================
# Incremental extraction
# ==========================================================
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
        raise ValueError(
        f"No available data for: {dataset_name}"
        )

    print("Number of selected chunks:", len(selected_timestamps))


    # looping through the timestamps
    for timestamp in selected_timestamps:
        # create the file_path first, to save the raw JSON
        file_path= ut.create_raw_json(filter_id, dataset_name, ut.REGION, ut.RESOLUTION, timestamp)

        file_exists = file_path.exists()

        is_recent_chunk = timestamp >= refresh_ts

        # Verify if the file path already exists:
        if file_exists and not is_recent_chunk:
            total_skipped += 1
            continue

        '''
        Download missing or weekly chunks
        '''
        # Construct time-series URL
        data_url_ts= ut.build_timeseries_url(filter_id, ut.REGION, ut.RESOLUTION, timestamp)
        # Retrieve data
        response=ut.fetch_with_retry(data_url_ts)
        #response= requests.get(data_url_ts, timeout= 60)
        #response.raise_for_status()
        data= response.json()

        # Validate the response before replacing a file
        series = data.get("series")

        if not isinstance(series, list) or not series:

            raise ValueError(
                f"Invalid or empty series: {data_url_ts}"
            )

        new_content = response.content

         # Compare existing and newly downloaded contents
        if file_exists:

            old_content = file_path.read_bytes()

            if old_content == new_content:

                total_unchanged += 1

                print("Unchanged:", file_path.name)

                continue

            # Replace revised file
            ut.save_raw_json(
                file_path,
                new_content
            )

            total_updated += 1

            print("Updated:", file_path.name)

        else:

            # Save newly available file
            ut.save_raw_json(
                file_path,
                new_content
            )
            total_new += 1
            print("New file:", file_path.name)

        print("Records:", len(series))


# ==========================================================
# Final summary
# ==========================================================

print("\n" + "=" * 60)
print("INCREMENTAL EXTRACTION SUMMARY")
print("=" * 60)

print("Reporting end date:", end_date)
print("Refresh start date:", refresh_start_date)

print("New files:", total_new)
print("Updated files:", total_updated)
print("Unchanged recent files:", total_unchanged)
print("Skipped historical files:", total_skipped)

print("Total files processed:",
      total_new
      + total_updated
      + total_unchanged
      + total_skipped)

print("SMARD incremental extraction completed!")
