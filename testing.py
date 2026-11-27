'''
Testing the environment
- sys: `sys` modules controls program input, output and error streams, enabling precise data handling
beyond standard input and print functions.
- dotenv: handle environment variables in Python applications from start to finish.


**Expected Outcome**

Python Version: 3.14.4 (main, Aug 20 2026, 10:41:58) [GCC 15.2.0]
# In WSL:
Python Interpreter: /home/namrota_ghosh/projects/energyMarket_smartMeter_pipeline/.venv/bin/python
Pandas Version: 3.1.1
Requests Version: 2.34.2
HTTP Status Code: 200
SMARD connection successful!

'''

import sys
import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()
print("Python Version:", sys.version)
print("Python Interpreter:", sys.executable)
print("Pandas Version:", pd.__version__)
print("Requests Version:", requests.__version__)

response = requests.get("https://www.smard.de", timeout=30)

print("HTTP Status Code:", response.status_code)

if response.status_code == 200:
    print("SMARD connection successful!")