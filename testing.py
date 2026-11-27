'''
Testing the environment
- sys: `sys` modules controls program input, output and error streams, enabling precise data handling
beyond standard input and print functions.
- dotenv: handle environment variables in Python applications from start to finish.


**Expected Outcome**
Python Version: 3.11.18 | packaged by Anaconda, Inc. | (main, Oct 26 2026, 18:13:29) [MSC v.1942 64 bit (AMD64)]
Python Interpreter: C:\Users\samra\anaconda3\envs\energy_pipeline\python.exe
Pandas Version: 3.1.1
Requests Version: 2.34.2
HTTP Status Code: 200
SMARD connection successful!

'''

import sys
import pandas as pd
import requests
from dotenv import load_dotenv

print("Python Version:", sys.version)
print("Python Interpreter:", sys.executable)
print("Pandas Version:", pd.__version__)
print("Requests Version:", requests.__version__)

response = requests.get("https://www.smard.de", timeout=30)

print("HTTP Status Code:", response.status_code)

if response.status_code == 200:
    print("SMARD connection successful!")