import requests
from pathlib import Path
import zipfile

download_uris = [
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2018_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q2.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q3.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2020_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2220_Q1.zip",
]

def extract_file(zip_path, filepath, filename):
    with zipfile.ZipFile(zip_path, "r") as zip_ref:
        zip_ref.extractall(filepath)
    zip_path.unlink()
    print(f"Extracted and deleted {filename} successfully")

def fetch_file():
    # your code here
    filepath = Path(__file__).parent / "downloads"
    filepath.mkdir(parents=True, exist_ok=True)
    for uri in download_uris:
        response = requests.get(uri)
        if response.status_code != 200:
            print(f"Failed to download {uri}: {response.status_code}")
            continue
        else:
            filename = uri.split("/")[-1]
            with open(filepath / filename, "wb") as f:
                f.write(response.content)
            print(f"Downloaded {filename} to {filepath} successfully")
            zip_path = filepath / filename
            extract_file(zip_path, filepath, filename)

if __name__ == "__main__":
    fetch_file()