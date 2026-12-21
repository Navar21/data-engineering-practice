from pathlib import Path
import csv
import requests
import pandas as pd
import time
from bs4 import BeautifulSoup

URL = 'https://www.ncei.noaa.gov/data/local-climatological-data/access/2021/'

MAX_RETRIES = 3

def convert_to_dataframe(file, filename, last_modified):
    print(f'Filename: {filename}')
    print(f'Last Modified: {last_modified}')
    dataframe = pd.read_csv(file)
    temperatures = pd.to_numeric(dataframe['HourlyDryBulbTemperature'], errors='coerce')
    if temperatures.isna().all():
        raise ValueError(f'No valid hourly temperatures found in {filename}')

    max_temperature = temperatures.max()
    print(f'Max Temperature: {max_temperature}')

def write_to_file(filename):
    filepath = Path(__file__).parent / "downloads"
    filepath.mkdir(parents=True, exist_ok=True)
    get_data = URL + filename
    response = requests.get(get_data)
    if response.status_code != 200:
        raise RunTimeError(f"Failed to download {get_data}: {response.status_code}")
    else:
        filename = get_data.split("/")[-1]
        file = filepath / filename
        with open(file, "wb") as f:
            f.write(response.content)
    return file

def fetch_content():
    # your code here
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(URL)
            if response.status_code != 200:
                raise RuntimeError(f"Request failed due to {response.status_code}")
            files = []
            soup = BeautifulSoup(response.text, 'html.parser')
            for row in soup.find_all("tr"):
                csv_link = row.find("a", href=True)
                last_modified = row.find("td", align="right")
                if csv_link and csv_link['href'].endswith('.csv') and last_modified:
                    last_modified = last_modified.get_text(strip=True)
                    files.append((last_modified, csv_link["href"]))
            if not files:
                raise RunTimeError(f"No csv files found at {URL}")
                         
            files.sort(key=lambda file: file[0], reverse=True)
            filename = files[0][1]
            last_modified = files[0][0]
            path = write_to_file(filename)
            convert_to_dataframe(path, filename, last_modified)
            break

        except requests.RequestException as e:
            if attempt == MAX_RETRIES:
                raise RuntimeError(
                    f"Request failed after {MAX_RETRIES} attempted"
                ) from e
            print(f"Trying again after {2 ** (attempt - 1)} seconds")
            time.sleep(2 ** (attempt - 1))        

if __name__ == "__main__":
    fetch_content()