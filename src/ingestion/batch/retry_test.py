import requests

from unittest.mock import patch, Mock
from src.ingestion import utility as ut

# Simulate a successful HTTP response
successful_response = Mock()
successful_response.status_code = 200

# Simulate two failures followed by success
with patch(
    "src.ingestion.utility.requests.get",
    side_effect=
        requests.exceptions.ConnectTimeout("Simulated persistent timeout")
        #requests.exceptions.ConnectTimeout("Simulated timeout"),
        #successful_response

):

    response = ut.fetch_with_retry("https://www.smard.de")

    print("Final status:", response.status_code)