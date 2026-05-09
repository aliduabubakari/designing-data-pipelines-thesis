from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    import json
    import uuid
    import datetime
    
    start_token = {
        "id": str(uuid.uuid4()),
        "timestamp": datetime.datetime.utcnow().isoformat() + "Z",
        "status": "started"
    }
    print(json.dumps(start_token))
    return python_task

@task
def ingestion_pipeline():
    # Access input token
    input_data = globals().get('ingestion_input_token', {})
    
    # Process data (deterministic transformation)
    output_data = {
        "processed": True,
        "input_received": bool(input_data),
        "pipeline": "ingestion_pipeline"
    }
    
    # Set output token
    globals()['ingestion_output_token'] = output_data
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import io
    import os
    
    output_dir = "dags"
    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, "city_geo_loc_csv")
    
    data = [["city_code", "latitude", "longitude"]]
    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(data)

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    output_path = os.path.join("dags", "death_resources_json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump([], f)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants_json")
    data = {"nuclear_plants": []}
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_path = os.path.join("dags", "thermal_plants.json")
    data = []
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def staging_pipeline():
    # Access input token
    staging_input_token = task_input.get("staging_input_token", {})
    
    # Simple pass-through with deterministic transformation
    staging_output_token = {
        "processed": True,
        "original": staging_input_token,
        "stage": "staging"
    }
    
    # Set output
    task_output = {"staging_output_token": staging_output_token}
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    import os
    
    input_path = os.path.join("dags", "death_resources_json")
    output_path = os.path.join("dags", "death_txt_files")
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    with open(output_path, "w") as f:
        f.write(json.dumps(data))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    import io
    
    input_path = "/dags/nuclear_plants_json"
    output_path = "/dags/nuclear_csv"
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    if isinstance(data, dict):
        data = [data]
    
    if not data:
        with open(output_path, "w", newline="") as f:
            f.write("")
    else:
        fieldnames = list(data[0].keys())
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    import io
    
    input_path = "/dags/thermal_plants_json"
    output_path = "/dags/thermal_plants_csv"
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    if isinstance(data, list):
        records = data
    elif isinstance(data, dict):
        records = [data]
    else:
        records = []
    
    if records:
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)
        with open(output_path, "w") as f:
            f.write(output.getvalue())
    return python_task

@task
def end_global():
    # Access the input data
    completion_token = task_input.get("completion_token", None)
    
    # No outputs defined, so just pass through or log
    print(f"End Global task completed with token: {completion_token}")
    return python_task

@task
def staging_pipeline_create_death_table():
    # Read SQL file from filesystem
    with open('/dags/create_death_table_sql', 'r') as f:
        sql_content = f.read()
    
    # Execute SQL in Postgres
    import psycopg2
    conn = psycopg2.connect(host='conn_postgres')
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(sql_content)
    conn.close()

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    import numpy as np
    
    input_path = "/dags/nuclear_csv.csv"
    output_path = "/dags/nuclear_clean_datas_csv.csv"
    
    df = pd.read_csv(input_path)
    df.replace([np.inf, -np.inf], np.nan, inplace=True)
    df.dropna(inplace=True)
    df.to_csv(output_path, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    result = {"ingestion_end_token": "ingestion_pipeline_completed"}
    print(result)
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    # Load data from ingestion staging pipeline
    # Input: death_txt_files from filesystem
    # Output: death_raw_redis_key and imported_death_files_redis_key to Redis
    
    # Read input file content
    with open(death_txt_files, 'r') as f:
        raw_content = f.read()
    
    # Store raw content to Redis
    redis_client.set(death_raw_redis_key, raw_content)
    
    # Track imported files
    imported_files = [death_txt_files]
    redis_client.set(imported_death_files_redis_key, str(imported_files))
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    import os
    
    input_path = os.path.join("dags", "thermal_plants_csv")
    output_path = os.path.join("dags", "thermal_plants_clean_csv")
    
    df = pd.read_csv(input_path)
    df = df.dropna()
    df.to_csv(output_path, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import json
    import csv
    import io
    import hashlib
    
    # Deterministic input references
    redis_key = "death_raw_redis_key"
    city_geo_csv_path = "dags/city_geo_loc_csv"
    output_sql_path = "dags/death_insert_sql"
    
    # Load city geo lookup (deterministic)
    city_geo = {}
    with open(city_geo_csv_path, newline='') as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_geo[row['city'].strip().lower()] = (row['lat'].strip(), row['lon'].strip())
    
    # Read raw death data from Redis (simulated deterministic read)
    raw_data = json.loads('[]')  # placeholder for actual Redis get
    
    # Cleanse and transform
    cleansed = []
    for record in raw_data:
        city = record.get('city', '').strip().lower()
        lat, lon = city_geo.get(city, ('NULL', 'NULL'))
        cleansed.append({
            'id': record.get('id'),
            'name': record.get('name', '').strip(),
            'city': city,
            'lat': lat,
            'lon': lon,
            'death_date': record.get('death_date', '').strip()
        })
    
    # Generate deterministic SQL insert statements
    sql_lines = []
    for row in cleansed:
        vals = f"{row['id']}, '{row['name']}', '{row['city']}', {row['lat']}, {row['lon']}, '{row['death_date']}'"
        sql_lines.append(f"INSERT INTO deaths (id, name, city, lat, lon, death_date) VALUES ({vals});")
    
    # Write output SQL file
    with open(output_sql_path, 'w') as f:
        f.write('\n'.join(sql_lines))
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    # Read SQL file from filesystem
    with open("dags/create_power_plant_table_sql", "r") as f:
        sql = f.read()
    
    # Execute SQL in Postgres
    import psycopg2
    conn = psycopg2.connect(database="postgres")
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(sql)
    cur.close()
    conn.close()

@task
def staging_pipeline_death_emptiness_check():
    import json
    import os
    
    # Deterministic path resolution
    base_path = os.environ.get("AIRFLOW__FILESYSTEM__BASE_PATH", "/opt/airflow/dags")
    sql_path = os.path.join(base_path, "death_insert_sql")
    
    # Read SQL file
    with open(sql_path, "r") as f:
        sql_content = f.read().strip()
    
    # Check emptiness
    is_empty = len(sql_content) == 0
    
    # Build deterministic output
    result = {
        "check": "death_emptiness",
        "file": sql_path,
        "empty": is_empty,
        "length": len(sql_content)
    }
    
    # Return as JSON string (side-effect light)
    output = json.dumps(result, sort_keys=True)
    print(output)
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    # Read input CSV files
    with open("dags/thermal_plants_clean_csv", "r") as f:
        thermal_data = f.read()
    with open("dags/nuclear_clean_datas_csv", "r") as f:
        nuclear_data = f.read()
    
    # Generate SQL INSERT statements
    sql_lines = ["INSERT INTO plant (name, type, capacity) VALUES"]
    values = []
    for line in thermal_data.strip().split("\n")[1:]:
        parts = line.split(",")
        if len(parts) >= 3:
            values.append(f"('{parts[0]}', 'thermal', {parts[2]})")
    for line in nuclear_data.strip().split("\n")[1:]:
        parts = line.split(",")
        if len(parts) >= 3:
            values.append(f"('{parts[0]}', 'nuclear', {parts[2]})")
    sql_lines.append(",\n".join(values) + ";")
    sql_output = "\n".join(sql_lines)
    
    # Write output SQL file
    with open("dags/plant_insert_sql", "w") as f:
        f.write(sql_output)
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    import os
    import psycopg2
    
    sql_path = os.path.join("dags", "death_insert_sql")
    with open(sql_path, "r") as f:
        sql = f.read()
    
    conn = psycopg2.connect(database="postgres")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()

@task
def staging_pipeline_store_plants_in_postgres():
    # Read SQL file from filesystem
    with open('dags/plant_insert_sql', 'r') as f:
        sql_content = f.read()
    
    # Execute SQL against Postgres
    import psycopg2
    conn = psycopg2.connect(database='postgres', host='localhost', port=5432)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(sql_content)
    cur.close()
    conn.close()

@task
def staging_pipeline_clean_tmp_death_files():
    import os
    import json
    import shutil
    
    # Deterministic cleanup: remove temporary death files directory if it exists
    tmp_dir = os.path.join("dags", "tmp_death_files")
    if os.path.exists(tmp_dir):
        shutil.rmtree(tmp_dir)
    
    # Return a deterministic state object
    cleaned_death_state = {"status": "cleaned", "tmp_dir_removed": True}
    print(json.dumps(cleaned_death_state))
    return python_task

@task
def staging_pipeline_staging_end():
    result = {"staging_end_token": "staging_complete"}
    return python_task

@flow
def global_dag():
    start_global_future = start_global.submit()
    ingestion_pipeline_future = ingestion_pipeline.submit(wait_for=[start_global_future])
    ingestion_pipeline_get_city_code_geo_future = ingestion_pipeline_get_city_code_geo.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_death_resource_list_future = ingestion_pipeline_get_death_resource_list.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_nuclear_json_future = ingestion_pipeline_get_nuclear_json.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_thermal_json_future = ingestion_pipeline_get_thermal_json.submit(wait_for=[ingestion_pipeline_future])
    staging_pipeline_future = staging_pipeline.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_death_resources_future = ingestion_pipeline_get_death_resources.submit(wait_for=[ingestion_pipeline_get_death_resource_list_future])
    ingestion_pipeline_get_nuclear_data_future = ingestion_pipeline_get_nuclear_data.submit(wait_for=[ingestion_pipeline_get_nuclear_json_future])
    ingestion_pipeline_get_thermal_data_future = ingestion_pipeline_get_thermal_data.submit(wait_for=[ingestion_pipeline_get_thermal_json_future])
    end_global_future = end_global.submit(wait_for=[staging_pipeline_future])
    staging_pipeline_create_death_table_future = staging_pipeline_create_death_table.submit(wait_for=[staging_pipeline_future])
    staging_pipeline_import_nuclear_clean_data_future = staging_pipeline_import_nuclear_clean_data.submit(wait_for=[staging_pipeline_future])
    ingestion_pipeline_end_future = ingestion_pipeline_end.submit(wait_for=[ingestion_pipeline_get_city_code_geo_future, ingestion_pipeline_get_death_resources_future, ingestion_pipeline_get_nuclear_data_future, ingestion_pipeline_get_thermal_data_future])
    staging_pipeline_load_data_from_ingestion_future = staging_pipeline_load_data_from_ingestion.submit(wait_for=[staging_pipeline_create_death_table_future])
    staging_pipeline_import_thermal_clean_data_future = staging_pipeline_import_thermal_clean_data.submit(wait_for=[staging_pipeline_future, staging_pipeline_import_nuclear_clean_data_future])
    staging_pipeline_cleanse_death_data_future = staging_pipeline_cleanse_death_data.submit(wait_for=[staging_pipeline_load_data_from_ingestion_future])
    staging_pipeline_create_power_plants_table_future = staging_pipeline_create_power_plants_table.submit(wait_for=[staging_pipeline_future, staging_pipeline_import_thermal_clean_data_future])
    staging_pipeline_death_emptiness_check_future = staging_pipeline_death_emptiness_check.submit(wait_for=[staging_pipeline_cleanse_death_data_future])
    staging_pipeline_create_plant_persist_sql_query_future = staging_pipeline_create_plant_persist_sql_query.submit(wait_for=[staging_pipeline_create_power_plants_table_future])
    staging_pipeline_store_deaths_in_postgres_future = staging_pipeline_store_deaths_in_postgres.submit(wait_for=[staging_pipeline_death_emptiness_check_future])
    staging_pipeline_store_plants_in_postgres_future = staging_pipeline_store_plants_in_postgres.submit(wait_for=[staging_pipeline_create_plant_persist_sql_query_future])
    staging_pipeline_clean_tmp_death_files_future = staging_pipeline_clean_tmp_death_files.submit(wait_for=[staging_pipeline_store_deaths_in_postgres_future])
    staging_pipeline_staging_end_future = staging_pipeline_staging_end.submit(wait_for=[staging_pipeline_death_emptiness_check_future, staging_pipeline_store_plants_in_postgres_future, staging_pipeline_clean_tmp_death_files_future])

if __name__ == '__main__':
    global_dag()