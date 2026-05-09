import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="airvisual_pipeline_lat_long_v1",
    default_args=default_args,
    description="Fetch hourly air-quality data from AirVisual API and load into PostgreSQL.",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["environmental_monitoring"],
) as dag:

    @task(task_id="get_airvisual_data_hourly")
    def get_airvisual_data_hourly(**kwargs) -> str:
        """
        Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
        """
        config_path = "config/config.conf"
        if not os.path.exists(config_path):
            raise AirflowException(f"Configuration file not found: {config_path}")

        config = {}
        with open(config_path, "r") as f:
            for line in f:
                if "=" in line:
                    key, value = line.strip().split("=", 1)
                    config[key] = value

        api_key = config.get("API_KEY")
        if not api_key:
            raise AirflowException("API_KEY not found in config file.")

        base_url = "http://api.airvisual.com/v2/nearest_city"
        params = {
            "lat": "13.79059242",
            "lon": "100.32622308",
            "key": api_key,
        }

        try:
            response = requests.get(base_url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
        except requests.exceptions.RequestException as e:
            raise AirflowException(f"API request failed: {e}")
        except json.JSONDecodeError as e:
            raise AirflowException(f"Invalid JSON response: {e}")

        if data.get("status") != "success":
            raise AirflowException(f"API returned error: {data.get('data', {}).get('message', 'Unknown error')}")

        output_path = "/opt/airflow/data/tmp_airvisual.json"
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)

        return output_path

    @task(task_id="read_data_airvisual")
    def read_data_airvisual(input_file: str, **kwargs) -> Dict[str, Any]:
        """
        Read and validate the downloaded JSON data structure.
        """
        if not os.path.exists(input_file):
            raise AirflowException(f"Input file not found: {input_file}")

        with open(input_file, "r") as f:
            try:
                data = json.load(f)
            except json.JSONDecodeError as e:
                raise AirflowException(f"Failed to decode JSON from {input_file}: {e}")

        required_keys = ["status", "data"]
        if not all(key in data for key in required_keys):
            raise AirflowException(f"Missing required keys in JSON. Expected: {required_keys}")

        if data["status"] != "success":
            raise AirflowException("API response status is not 'success'.")

        data_section = data.get("data", {})
        if not isinstance(data_section, dict):
            raise AirflowException("'data' field is not a dictionary.")

        required_data_keys = ["city", "state", "country", "current"]
        if not all(key in data_section for key in required_data_keys):
            raise AirflowException(f"Missing required keys in 'data'. Expected: {required_data_keys}")

        current = data_section.get("current", {})
        required_current_keys = ["pollution", "weather"]
        if not all(key in current for key in required_current_keys):
            raise AirflowException(f"Missing required keys in 'current'. Expected: {required_current_keys}")

        return data

    @task(task_id="load_data_airvisual_to_postgresql")
    def load_data_airvisual_to_postgresql(validated_data: Dict[str, Any], **kwargs) -> None:
        """
        Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
        """
        postgres_conn_id = "postgres_conn"
        hook = PostgresHook(postgres_conn_id=postgres_conn_id)
        conn = hook.get_conn()
        cursor = conn.cursor()

        data_section = validated_data.get("data", {})
        current = data_section.get("current", {})
        pollution = current.get("pollution", {})
        weather = current.get("weather", {})

        ts_string = pollution.get("ts", weather.get("ts"))
        if ts_string:
            try:
                ts_dt = datetime.fromisoformat(ts_string.replace("Z", "+00:00"))
            except ValueError:
                ts_dt = datetime.utcnow()
        else:
            ts_dt = datetime.utcnow()

        city = data_section.get("city", "Unknown")
        state = data_section.get("state", "Unknown")
        country = data_section.get("country", "Unknown")
        latitude = data_section.get("location", {}).get("coordinates", [None, None])[1]
        longitude = data_section.get("location", {}).get("coordinates", [None, None])[0]

        aqius = pollution.get("aqius", -1)
        mainus = pollution.get("mainus", "Unknown")
        aqicn = pollution.get("aqicn", -1)
        maincn = pollution.get("maincn", "Unknown")

        temperature = weather.get("tp", None)
        pressure = weather.get("pr", None)
        humidity = weather.get("hu", None)
        wind_speed = weather.get("ws", None)
        wind_direction = weather.get("wd", None)
        weather_code = weather.get("ic", "Unknown")

        mapping_pollution_path = "/opt/airflow/config/mapping_main_pollution.json"
        mapping_weather_path = "/opt/airflow/config/mapping_weather_code.json"

        pollution_mapping = {}
        if os.path.exists(mapping_pollution_path):
            with open(mapping_pollution_path, "r") as f:
                pollution_mapping = json.load(f)

        weather_mapping = {}
        if os.path.exists(mapping_weather_path):
            with open(mapping_weather_path, "r") as f:
                weather_mapping = json.load(f)

        mainus_desc = pollution_mapping.get(mainus, mainus)
        maincn_desc = pollution_mapping.get(maincn, maincn)
        weather_desc = weather_mapping.get(weather_code, weather_code)

        try:
            cursor.execute("""
                INSERT INTO "dimDateTimeTable" (timestamp, hour, day, month, year)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING datetime_id;
            """, (ts_dt, ts_dt.hour, ts_dt.day, ts_dt.month, ts_dt.year))
            datetime_id_result = cursor.fetchone()
            if datetime_id_result:
                datetime_id = datetime_id_result[0]
            else:
                cursor.execute("""
                    SELECT datetime_id FROM "dimDateTimeTable"
                    WHERE timestamp = %s;
                """, (ts_dt,))
                datetime_id_result = cursor.fetchone()
                datetime_id = datetime_id_result[0] if datetime_id_result else None

            cursor.execute("""
                INSERT INTO "dimLocationTable" (city, state, country, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING location_id;
            """, (city, state, country, latitude, longitude))
            location_id_result = cursor.fetchone()
            if location_id_result:
                location_id = location_id_result[0]
            else:
                cursor.execute("""
                    SELECT location_id FROM "dimLocationTable"
                    WHERE city = %s AND state = %s AND country = %s;
                """, (city, state, country))
                location_id_result = cursor.fetchone()
                location_id = location_id_result[0] if location_id_result else None

            cursor.execute("""
                INSERT INTO "dimMainPollutionTable" (pollutant_code_us, pollutant_desc_us, pollutant_code_cn, pollutant_desc_cn)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING pollution_id;
            """, (mainus, mainus_desc, maincn, maincn_desc))
            pollution_id_result = cursor.fetchone()
            if pollution_id_result:
                pollution_id = pollution_id_result[0]
            else:
                cursor.execute("""
                    SELECT pollution_id FROM "dimMainPollutionTable"
                    WHERE pollutant_code_us = %s AND pollutant_code_cn = %s;
                """, (mainus, maincn))
                pollution_id_result = cursor.fetchone()
                pollution_id = pollution_id_result[0] if pollution_id_result else None

            cursor.execute("""
                INSERT INTO "factairvisualtable" (
                    datetime_id, location_id, pollution_id,
                    aqius, aqicn,
                    temperature, pressure, humidity, wind_speed, wind_direction,
                    weather_code, weather_description
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING;
            """, (
                datetime_id, location_id, pollution_id,
                aqius, aqicn,
                temperature, pressure, humidity, wind_speed, wind_direction,
                weather_code, weather_desc
            ))

            conn.commit()
        except Exception as e:
            conn.rollback()
            raise AirflowException(f"Database insertion failed: {e}")
        finally:
            cursor.close()
            conn.close()

    # Define task dependencies
    fetch_task = get_airvisual_data_hourly()
    validate_task = read_data_airvisual(fetch_task)
    load_task = load_data_airvisual_to_postgresql(validate_task)

    fetch_task >> validate_task >> load_task