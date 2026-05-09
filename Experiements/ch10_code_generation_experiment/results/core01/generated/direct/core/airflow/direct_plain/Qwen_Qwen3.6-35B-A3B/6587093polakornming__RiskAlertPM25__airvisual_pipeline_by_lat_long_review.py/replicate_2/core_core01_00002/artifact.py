import os
import json
import requests
from datetime import timedelta, datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.postgres import PostgresHook

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

def get_airvisual_data_hourly(**kwargs):
    config_path = "config/config.conf"
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    api_key = "default_api_key"
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                if line.startswith("API_KEY="):
                    api_key = line.split("=", 1)[1].strip()
                    break

    params = {
        "lat": "13.79059242",
        "lon": "100.32622308",
        "key": api_key
    }

    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    with open(output_path, "w") as f:
        json.dump(response.json(), f, indent=2)

    print(f"Successfully saved AirVisual data to {output_path}")

def read_data_airvisual(**kwargs):
    input_path = "/opt/airflow/data/tmp_airvisual.json"

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    with open(input_path, "r") as f:
        data = json.load(f)

    if "data" not in data:
        raise ValueError("Invalid AirVisual API response structure: missing 'data' key")

    print("Data validation successful.")
    return data

def load_data_airvisual_to_postgresql(**kwargs):
    json_path = "/opt/airflow/data/tmp_airvisual.json"
    pollution_map_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_map_path = "/opt/airflow/config/mapping_weather_code.json"

    with open(json_path, "r") as f:
        raw_data = json.load(f)

    with open(pollution_map_path, "r") as f:
        pollution_map = json.load(f)

    with open(weather_map_path, "r") as f:
        weather_map = json.load(f)

    data = raw_data.get("data", {})
    current = data.get("current", {})

    ts = current.get("ts", datetime.now().isoformat())
    city = current.get("city", "Unknown")
    state = current.get("state", "Unknown")
    country = current.get("country", "Unknown")
    lat = current.get("coordinates", {}).get("lat", 0)
    lon = current.get("coordinates", {}).get("lon", 0)
    aqi = current.get("aqi", 0)
    main_pollution = current.get("mainPollutant", "pm25")
    temp = current.get("tp", 0)
    hum = current.get("hu", 0)
    weather_code = current.get("ic", "01d")

    mapped_pollution = pollution_map.get(main_pollution, main_pollution)
    mapped_weather = weather_map.get(weather_code, weather_code)

    hook = PostgresHook(postgres_conn_id="postgres_conn")

    hook.run("""
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, state, country) DO UPDATE
        SET latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude;
    """, parameters=(city, state, country, lat, lon))

    hook.run("""
        INSERT INTO dimDateTimeTable (timestamp)
        VALUES (%s)
        ON CONFLICT (timestamp) DO NOTHING;
    """, parameters=(ts,))

    hook.run("""
        INSERT INTO dimMainPollutionTable (pollutant_code, mapped_pollutant)
        VALUES (%s, %s)
        ON CONFLICT (pollutant_code) DO UPDATE
        SET mapped_pollutant = EXCLUDED.mapped_pollutant;
    """, parameters=(main_pollution, mapped_pollution))

    hook.run("""
        INSERT INTO factairvisualtable (timestamp, city, aqi, main_pollutant, temperature, humidity, weather_code)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (timestamp, city) DO NOTHING;
    """, parameters=(ts, city, aqi, mapped_pollution, temp, hum, mapped_weather))

    print("Data successfully loaded into PostgreSQL.")

with DAG(
    dag_id="airvisual_pipeline_lat_long_v1",
    default_args=default_args,
    description="Fetch hourly air-quality data from AirVisual API, validate, and load to PostgreSQL",
    schedule_interval="@daily",
    catchup=False,
    tags=["environmental_monitoring", "airvisual"]
) as dag:

    t1 = PythonOperator(
        task_id="get_airvisual_data_hourly",
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    t2 = PythonOperator(
        task_id="read_data_airvisual",
        python_callable=read_data_airvisual,
    )

    t3 = PythonOperator(
        task_id="load_data_airvisual_to_postgresql",
        python_callable=load_data_airvisual_to_postgresql,
    )

    t1 >> t2 >> t3