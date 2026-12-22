import json
import csv
from pathlib import Path

def flatten_json(data):
    result ={}
    for key, value in data.items():
        if isinstance(value, dict):
            result.update(flatten_json(value))
        else:
            result[key] = value
    return result

def convert_to_csv(json_files):
    rows = []
    for json_file in json_files:
        with open(json_file, "r", encoding="utf-8") as f:
            data = json.load(f)
            rows.append(flatten_json(data))
    if not rows:
        raise ValueError("No .json files found")
    fieldnames = list(dict.fromkeys(key for row in rows for key in row))

    with open("output.csv", "w", newline="", encoding="utf-8") as csv_file:
        # Use the keys from the first dictionary as column headers
        writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

def fetch_json_data():
    # your code here
    data_dir = Path(__file__).parent / "data"
    json_files = [file for file in data_dir.rglob("*.json")]
    return json_files

if __name__ == "__main__":
    json_files = fetch_json_data()
    convert_to_csv(json_files)