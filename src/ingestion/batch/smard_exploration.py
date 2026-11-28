
'''
References:

1. https://smard.api.bund.dev/

2. https://github.com/bundesAPI/smard-api/blob/main/README.md


'''

import requests
import pandas as pd

BASE_URL= " https://www.smard.de/app/chart_data"


#filter_id= "410" # Power consumption: Total (grid load)
filter_id= "411" # Forecasted Power consumption: Total (grid load) -> testing
region= "DE"     # Germany
resolution= "hour" # hourly

url= f"{BASE_URL}/{filter_id}/{region}/index_{resolution}.json"

response = requests.get(url, timeout=60)

data= response.json()

print("Response keys:", data.keys())

timestamps = data["timestamps"]

print("Number of timestamps:", len(timestamps))
print("First 5 timestamps:", timestamps[:5])
print("Last 5 timestamps:", timestamps[-5:])

dates = pd.to_datetime(timestamps, unit="ms", utc=True)

print("\nFirst 5 dates:")
print(dates[:5])

print("\nLast 5 dates:")
print(dates[-5:])