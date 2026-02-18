import requests
from requests.auth import HTTPBasicAuth

# Replace this URL with your localhost
url = "http://localhost:8080/api/v1/users"

data = {
    "username": "admin",
    "first_name": "Admin",
    "last_name": "User",
    "email": "admin@example.com",
    "role_name": "Admin",
    "is_active": True,
    "password": "admin"
}

# Use the default airflow user provided by standalone
# In some setups this is blank/auto, sometimes "airflow/airflow"
auth = HTTPBasicAuth("airflow", "airflow") 

response = requests.post(url, json=data, auth=auth)
print(response.status_code, response.text)
