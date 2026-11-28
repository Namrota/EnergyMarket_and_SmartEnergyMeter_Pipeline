import datetime
import pandas as pd

selected_time= pd.Timestamp("2024-12-30", tz="Europe/Berlin")

target_timestamp= int(selected_time.timestamp() * 1000)

print(f"Timestamp: {target_timestamp}")