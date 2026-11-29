
'''
References:

1. https://smard.api.bund.dev/

2. https://github.com/bundesAPI/smard-api/blob/main/README.md


'''

import requests
import pandas as pd
from src.ingestion import utility as ut


for filter_id, dataset_name in ut.FILTERS.items():

    print("\n" + "=" * 60)
    print("Dataset:", dataset_name)
    print("Filter ID:", filter_id)
    print("=" * 60)

    # Construct index URL
    url = ut.build_index_url(
        filter_id, ut.REGION, ut.RESOLUTION
    )

    print("URL:", url)

    # Retrieve available timestamps
    response = requests.get(url, timeout=60)

    print("HTTP Status Code:", response.status_code)

    # Check endpoint availability
    if not response.ok:
        print("Unable to retrieve dataset")
        continue

    data = response.json()

    print("Response keys:", data.keys())

    timestamps = sorted(data["timestamps"])

    if not timestamps:
        print("No available timestamps")
        continue

    print("Number of timestamps:", len(timestamps))
    print("First 5 timestamps:", timestamps[:5])
    print("Last 5 timestamps:", timestamps[-5:])

    # Convert Unix timestamps to datetime
    dates = pd.to_datetime(
        timestamps, unit="ms", utc=True
    ).tz_convert(ut.TIMEZONE)

    print("\nFirst 5 dates:")
    print(dates[:5])

    print("\nLast 5 dates:")
    print(dates[-5:])
