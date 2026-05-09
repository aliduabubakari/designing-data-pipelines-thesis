import json
import datetime
import requests
import psycopg2
from dagster import op, job, resource, In, Out, Field, String, Float


@resource(config_schema={"connection_string": Field(str, is_required=True)})
def postgres_resource(context):
    conn = psycopg2.connect(context.resource_config["connection_string"])
    context.log.info("PostgreSQL connection established.")
    yield conn
    conn.close()


@resource(config_schema={
    "api_key": Field(str, is_required=True),
    "latitude": Field(float, is_required=True),
    "longitude": Field(float, is_required=True),
    "city": Field(str, is_required=True),
    "state": Field(str, is_required=True),
    "country": Field(str, is_required=True),
    "temp_file_path": Field(str, default_value="/opt/airflow/data/tmp_airvisual.json"),
    "pollution_mapping_path": Field(str, default_value="/opt/airflow/config/mapping_main_pollution.json"),
    "weather_mapping_path": Field(str, default_value="/opt/airflow/config/mapping_weather_code.json")
})
def airvisual_config_resource(context):
    return context.resource_config


@op(
    out=Out(dagster_type=str),
    retries=2,
    retry_delay=300
)
def get_airvisual_data_hourly(context):
    # Mechanism: http_request
    config = context.resources.airvisual_config
    url = (
        f"http://api.airvisual.com/v2/nearest_city"
        f"?lat={config['latitude']}&lon={config['longitude']}&key={config['api_key']}"
    )
    context.log.info(f"Fetching hourly air-quality data from AirVisual API: {url}")
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.json()

    # Persist to temporary JSON file
    with open(config['temp_file_path'], 'w') as f:
        json.dump(data, f, indent=2)
    context.log.info(f"API response persisted to {config['temp_file_path']}")
    return config['temp_file_path']


@op(
    ins={"json_path": In(dagster_type=str)},
    out=Out(dagster_type=dict)
)
def read_data_airvisual(context, json_path):
    # Mechanism: python_callable (validation)
    with open(json_path, 'r') as f:
        data = json.load(f)

    # Validate JSON payload structure
    if "data" not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' key.")
    context.log.info("JSON payload validated successfully.")
    return data


@op(
    ins={"validated_data": In(dagster_type=dict)},
    config_schema={
        "fact_table": Field(str, default_value="factairvisualtable"),
        "dim_datetime_table": Field(str, default_value="dimDateTimeTable"),
        "dim_location_table": Field(str, default_value="dimLocationTable"),
        "dim_pollution_table": Field(str, default_value="dimMainPollutionTable")
    }
)
def load_data_airvisual_to_postgresql(context, validated_data):
    # Mechanism: sql_query + python_callable (transform & load)
    config = context.resources.airvisual_config
    conn = context.resources.postgres
    cur = conn.cursor()

    # Load local mapping files
    with open(config['pollution_mapping_path'], 'r') as f:
        pollution_map = json.load(f)
    with open(config['weather_mapping_path'], 'r') as f:
        weather_map = json.load(f)

    # Extract records (handle both 'list' and 'current' response formats)
    records = []
    data_obj = validated_data.get("data", {})
    if "list" in data_obj:
        records = data_obj["list"]
    elif "current" in data_obj:
        records = [data_obj["current"]]
    else:
        records = [data_obj]

    for rec in records:
        city = rec.get("city", config['city'])
        state = rec.get("state", config['state'])
        country = rec.get("country", config['country'])
        lat = rec.get("coord", {}).get("lat", config['latitude'])
        lon = rec.get("coord", {}).get("lon", config['longitude'])
        ts_epoch = rec.get("time", {}).get("s", 0)
        ts_str = datetime.datetime.utcfromtimestamp(ts_epoch).strftime('%Y-%m-%d %H:%M:%S') if ts_epoch else None

        aqi = rec.get("aqi", 0)
        main_pollutant = rec.get("mainaqp", "")
        pollution = rec.get("pollution", {})
        weather = rec.get("weather", {})

        pm25 = pollution.get("pm25", 0)
        pm10 = pollution.get("pm10", 0)
        mapped_pollution = pollution_map.get(main_pollutant, main_pollutant)

        temp = weather.get("t", 0)
        humidity = weather.get("h", 0)
        wind_speed = weather.get("ws", 0)
        weather_code = weather.get("ic", "")
        mapped_weather = weather_map.get(weather_code, weather_code)

        # Load dimensions (upsert with ON CONFLICT DO NOTHING)
        cur.execute("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO NOTHING
        """, (city, state, country, lat, lon))

        cur.execute("""
            INSERT INTO dimMainPollutionTable (main_pollutant, mapped_pollution)
            VALUES (%s, %s)
            ON CONFLICT (main_pollutant) DO NOTHING
        """, (main_pollutant, mapped_pollution))

        cur.execute("""
            INSERT INTO dimDateTimeTable (timestamp, date, hour)
            VALUES (%s, %s, %s)
            ON CONFLICT (timestamp) DO NOTHING
        """, (ts_str, ts_str[:10] if ts_str else None, ts_str[11:13] if ts_str else None))

        # Load fact table (upsert to guard against duplicate inserts)
        cur.execute("""
            INSERT INTO factairvisualtable (
                timestamp, city, state, country, latitude, longitude, aqi, pm25, pm10,
                main_pollutant, mapped_pollution, temperature, humidity, wind_speed, mapped_weather
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (timestamp, city, state, country) DO UPDATE SET
                aqi = EXCLUDED.aqi, pm25 = EXCLUDED.pm25, pm10 = EXCLUDED.pm10,
                main_pollutant = EXCLUDED.main_pollutant, mapped_pollution = EXCLUDED.mapped_pollution,
                temperature = EXCLUDED.temperature, humidity = EXCLUDED.humidity,
                wind_speed = EXCLUDED.wind_speed, mapped_weather = EXCLUDED.mapped_weather
        """, (ts_str, city, state, country, lat, lon, aqi, pm25, pm10, main_pollutant, mapped_pollution, temp, humidity, wind_speed, mapped_weather))

    conn.commit()
    cur.close()
    context.log.info("Transformed data loaded successfully into PostgreSQL.")


@job(
    resource_defs={
        "postgres": postgres_resource,
        "airvisual_config": airvisual_config_resource
    }
)
def airvisual_pipeline_lat_long_v1():
    json_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_path)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == '__main__':
    airvisual_pipeline_lat_long_v1.execute_in_process()