import json
import os
import time
from typing import Any, Dict

import requests
from dagster import job, op, RetryPolicy


@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300)  # 5 minutes
)
def get_airvisual_data_hourly() -> str:
    # Load config from file
    config_path = "config/config.conf"
    config = {}
    if os.path.exists(config_path):
        with open(config_path) as f:
            for line in f:
                if "=" in line:
                    key, val = line.strip().split("=", 1)
                    config[key] = val

    # Use defaults if config missing
    params = {
        "city": config.get("CITY", "Salaya"),
        "state": config.get("STATE", "Nakhon Pathom"),
        "country": config.get("COUNTRY", "Thailand"),
        "lat": config.get("LATITUDE", "13.79059242"),
        "lon": config.get("LONGITUDE", "100.32622308"),
        "key": config.get("API_KEY", ""),
    }

    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()

    data = response.json()
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(data, f)

    return output_path


@op
def read_data_airvisual(tmp_json_path: str) -> Dict[str, Any]:
    with open(tmp_json_path) as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if "data" not in data or not isinstance(data["data"], dict):
        raise ValueError("Invalid JSON structure: missing 'data' field")

    return data["data"]


@op
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
) -> None:
    # Load mapping files
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"

    with open(pollution_mapping_path) as f:
        pollution_mapping = json.load(f)
    with open(weather_mapping_path) as f:
        weather_mapping = json.load(f)

    # Simulate database load logic (in real use, connect to PostgreSQL and insert)
    # Here we just log that we would load
    print("Loading data into PostgreSQL tables...")

    # Example transformation and insertion logic would go here
    # Tables: factairvisualtable, dimDateTimeTable, dimLocationTable, dimMainPollutionTable
    # Guard against duplicates as per business logic (not implemented in detail)

    # For demo, just assert data is present
    assert validated_data.get("city") is not None


@job
def airvisual_pipeline_lat_long_v1():
    tmp_path = get_airvisual_data_hourly()
    validated = read_data_airvisual(tmp_path)
    load_data_airvisual_to_postgresql(validated)


if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1.execute_in_process()