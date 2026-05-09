import json
import os
import requests
import psycopg2
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API, validate, and load to PostgreSQL',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring', 'airvisual'],
) as dag:

    def get_airvisual_data_hourly(**kwargs):
        """Fetch hourly air-quality data from the AirVisual API and persist as JSON."""
        api_key = os.getenv("AIRVISUAL_API_KEY", "default_api_key")
        city = "Salaya"
        state = "Nakhon Pathom"
        country = "Thailand"
        lat = "13.79059242"
        lon = "100.32622308"
        output_path = "/opt/airflow/data/tmp_airvisual.json"

        url = f"http://api.airvisual.com/v2/nearest_city?lat={lat}&lon={lon}&key={api_key}"
        response = requests.get(url)
        response.raise_for_status()

        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(response.json(), f, indent=2)
        print(f"Successfully fetched and saved data to {output_path}")

    def read_data_airvisual(**kwargs):
        """Read and validate the downloaded JSON data structure."""
        input_path = "/opt/airflow/data/tmp_airvisual.json"
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")

        with open(input_path, "r") as f:
            data = json.load(f)

        if "data" not in data:
            raise ValueError("Invalid JSON structure: missing 'data' key")

        kwargs['ti'].xcom_push(key="validated_airvisual_data", value=data)
        print("Data validated successfully.")

    def load_data_airvisual_to_postgresql(**kwargs):
        """Transform validated air-quality data and load into PostgreSQL tables."""
        ti = kwargs['ti']
        data = ti.xcom_pull(task_ids='read_data_airvisual', key='validated_airvisual_data')
        if not data:
            raise ValueError("No validated data found in XCom.")

        mapping_pollution_path = "/opt/airflow/config/mapping_main_pollution.json"
        mapping_weather_path = "/opt/airflow/config/mapping_weather_code.json"

        with open(mapping_pollution_path, "r") as f:
            pollution_map = json.load(f)
        with open(mapping_weather_path, "r") as f:
            weather_map = json.load(f)

        conn = psycopg2.connect(
            host=os.getenv("PG_HOST", "localhost"),
            port=os.getenv("PG_PORT", "5432"),
            dbname=os.getenv("PG_DB", "airvisual_db"),
            user=os.getenv("PG_USER", "airflow"),
            password=os.getenv("PG_PASSWORD", "airflow")
        )
        cur = conn.cursor()

        try:
            records = data.get("data", [])
            for record in records:
                city_info = record.get("city", {})
                location = city_info.get("location", {})
                ts = city_info.get("timezone", "UTC")

                cur.execute("""
                    INSERT INTO dimDateTimeTable (timestamp)
                    VALUES (%s)
                    ON CONFLICT (timestamp) DO NOTHING;
                """, (ts,))

                cur.execute("""
                    INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (city) DO NOTHING;
                """, (
                    city_info.get("name", ""),
                    city_info.get("state", ""),
                    city_info.get("country", ""),
                    location.get("latitude", 0),
                    location.get("longitude", 0)
                ))

                cur.execute("""
                    INSERT INTO dimMainPollutionTable (pollution_mapping)
                    VALUES (%s)
                    ON CONFLICT DO NOTHING;
                """, (json.dumps(pollution_map),))

                cur.execute("""
                    INSERT INTO factairvisualtable (timestamp, city, state, country, lat, lon, pollution_data, weather_data)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (timestamp, city) DO NOTHING;
                """, (
                    ts,
                    city_info.get("name", ""),
                    city_info.get("state", ""),
                    city_info.get("country", ""),
                    location.get("latitude", 0),
                    location.get("longitude", 0),
                    json.dumps(pollution_map),
                    json.dumps(weather_map)
                ))

            conn.commit()
            print("Data loaded to PostgreSQL successfully.")
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            cur.close()
            conn.close()

    t1 = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    t2 = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
    )

    t3 = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    t1 >> t2 >> t3