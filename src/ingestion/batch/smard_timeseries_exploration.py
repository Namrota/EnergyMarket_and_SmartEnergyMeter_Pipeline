

'''

For selected timeseries, as an example:
timeseries=$(curl -m 60 'https://www.smard.de/app/chart_data/1223/DE/1223_DE_hour_1627855200000.json')

'''

import requests
import pandas as pd

BASE_URL= "https://www.smard.de/app/chart_data"



filters= {

"410": "actual_electricity_consumption",
"411": "forecasted_electricty_consumption"

}

region= "DE"     # Germany
resolution= "hour" # hourly

# Week beginning 30 December 2024
timestamp= "1735513200000"

for filter_id, dataset_name in filters.items():

    data_url= f"{BASE_URL}/{filter_id}/{region}/{filter_id}_{region}_{resolution}_{timestamp}.json"

    print("\nDataset: ", dataset_name)
    print("URL: ", data_url)

    response= requests.get(data_url, timeout=60)

    print("HTTP Status Code: ", response.status_code)

    response.raise_for_status() #raises HTTP Error, if one occurred
