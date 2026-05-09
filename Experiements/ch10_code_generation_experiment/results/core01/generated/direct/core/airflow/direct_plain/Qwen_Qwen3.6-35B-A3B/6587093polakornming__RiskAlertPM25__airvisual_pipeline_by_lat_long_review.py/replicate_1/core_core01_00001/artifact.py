import os
import json
import logging
import requests
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)


def fetch_airvisual_data(**kwargs):
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    Mechanism: http_request (via requests library)
    """
    config_path = "config/config.conf"
    # Read API key from config or environment; fallback to safe default
    api_key = os.environ.get("AIRVISUAL_API_KEY", "demo_key")
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                if line.strip().startswith("API_KEY="):
                    api_key = line.strip().split("=", 1)[1].strip()
                    break

    params = {
        "city": "Salaya",
        "state": "Nakhon Pathom",
        "country": "Thailand",
        "lat": 13.79059242,
        "lon": 100.32622308,
        "key": api_key
    }

    url = "http://api.airvisual.com/v2/nearest_city"
    logger.info("Fetching AirVisual data for %s, %s, %s", params["city"], params["state"], params["country"])

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    output_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(response.json(), f, indent=2)

    logger.info("Successfully saved AirVisual data to %s", output_path)
    return output_path


def validate_airvisual_data(**kwargs):
    """
    Read and validate the downloaded JSON data structure.
    Mechanism: python_callable
    """
    input_path = "/opt/airflow/data/tmp_airvisual.json"
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    with open(input_path, "r") as f:
        data = json.load(f)

    if not isinstance(data, dict) or "data" not in data:
        raise ValueError("Invalid JSON structure: missing expected 'data' key or root is not a dictionary")

    ti = kwargs["ti"]
    ti.xcom_push(key="validated_airvisual_data", value=data)
    logger.info("Successfully validated AirVisual JSON payload.")
    return "Validation successful"


def load_airvisual_to_postgres(**kwargs):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    Mechanism: sql_query (via PostgresHook)
    """
    ti = kwargs["ti"]
    data = ti.xcom_pull(task_ids="read_data_airvisual", key="validated_airvisual_data")
    if not data:
        raise ValueError("No validated data found in XCom for loading.")

    # Load mapping files
    pollution_map_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_map_path = "/opt/airflow/config/mapping_weather_code.json"

    with open(pollution_map_path, "r") as f:
        pollution_map = json.load(f)
    with open(weather_map_path, "r") as f:
        weather_map = json.load(f)

    hook = PostgresHook(postgres_conn_id="postgres_conn")
    conn = hook.get_conn()
    cursor = conn.cursor()

    records = data.get("data", [])
    if isinstance(records, dict):
        records = [records]

    for record in records:
        dt_info = record.get("datetime", {})
        ts = dt_info.get("s", datetime.now().timestamp())
        city = record.get("city", "Unknown")
        state = record.get("state", "Unknown")
        country = record.get("country", "Unknown")
        coords = record.get("coordinates", {})
        lat = coords.get("latitude", 0)
        lon = coords.get("longitude", 0)

        current = record.get("current", {})
        pollution = current.get("pollution", {})
        aqi = pollution.get("aqius", 0)
        main_pollutant = pollution.get("mainus", "unknown")

        weather = current.get("weather", {})
        temp = weather.get("tp", 0)
        weather_code = weather.get("ic", "01d")

        mapped_pollutant = pollution_map.get(main_pollutant, main_pollutant)
        mapped_weather = weather_map.get(weather_code, weather_code)

        # Insert/Update Dimensions (guard against duplicates)
        cursor.execute("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO NOTHING
        """, (city, state, country, lat, lon))

        cursor.execute("""
            INSERT INTO dimMainPollutionTable (pollutant_code, mapped_pollutant)
            VALUES (%s, %s)
            ON CONFLICT (pollutant_code) DO UPDATE SET mapped_pollutant = EXCLUDED.mapped_pollutant
        """, (main_pollutant, mapped_pollutant))

        cursor.execute("""
            INSERT INTO dimDateTimeTable (timestamp, weather_code, mapped_weather)
            VALUES (%s, %s, %s)
            ON CONFLICT (timestamp) DO NOTHING
        """, (ts, weather_code, mapped_weather))

        # Insert Fact with duplicate guard
        cursor.execute("""
            INSERT INTO factairvisualtable (location_id, datetime_id, pollution_id, aqi, temperature)
            VALUES (
                (SELECT id FROM dimLocationTable WHERE city=%s AND state=%s AND country=%s),
                (SELECT id FROM dimDateTimeTable WHERE timestamp=%s),
                (SELECT id FROM dimMainPollutionTable WHERE pollutant_code=%s),
                %s, %s
            )
            ON CONFLICT DO NOTHING
        """, (city, state, country, ts, main_pollutant, aqi, temp))

    conn.commit()
    cursor.close()
    conn.close()
    logger.info("Successfully loaded transformed data into PostgreSQL tables.")
    return "Data loaded successfully"


with DAG(
    dag_id="airvisual_pipeline_lat_long_v1",
    schedule_interval="0 6 * * *",
    catchup=False,
    default_args={
        "owner": "airflow",
        "email_on_failure": False,
        "email_on_retry": False,
    },
    description="Fetch hourly air-quality data from AirVisual API, validate, and load into PostgreSQL.",
    start_date=datetime(2023, 1, 1),
    tags=["environmental_monitoring", "batch"],
) as dag:

    t_get_data = PythonOperator(
        task_id="get_airvisual_data_hourly",
        python_callable=fetch_airvisual_data,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    t_validate = PythonOperator(
        task_id="read_data_airvisual",
        python_callable=validate_airvisual_data,
    )

    t_load = PythonOperator(
        task_id="load_data_airvisual_to_postgresql",
        python_callable=load_airvisual_to_postgres,
    )

    t_get_data >> t_validate >> t_load