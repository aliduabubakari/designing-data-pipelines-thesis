from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    start_token = {"status": "initialized", "task": "start_global"}
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = ingestion_input_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    from pathlib import Path
    
    output_dir = Path("dags")
    output_dir.mkdir(exist_ok=True)
    output_file = output_dir / "city_geo_loc_csv.csv"
    
    records = [
        {"city_code": "NYC", "latitude": 40.7128, "longitude": -74.0060},
        {"city_code": "LON", "latitude": 51.5074, "longitude": -0.1278},
        {"city_code": "TYO", "latitude": 35.6762, "longitude": 139.6503}
    ]
    
    with open(output_file, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["city_code", "latitude", "longitude"])
        writer.writeheader()
        writer.writerows(records)

@task
def ingestion_pipeline_get_death_resource_list():
    import os
    import json
    
    base_path = "dags"
    output_filename = "death_resources_json.json"
    output_path = os.path.join(base_path, output_filename)
    
    os.makedirs(base_path, exist_ok=True)
    
    data = []
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(data, f)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    nuclear_plants_data = [
        {"id": "NP-001", "name": "Facility Alpha", "capacity_mw": 1100, "status": "operational"},
        {"id": "NP-002", "name": "Facility Beta", "capacity_mw": 950, "status": "operational"},
        {"id": "NP-003", "name": "Facility Gamma", "capacity_mw": 1200, "status": "maintenance"}
    ]
    
    output_directory = "dags"
    output_filename = "nuclear_plants_json.json"
    output_path = os.path.join(output_directory, output_filename)
    
    os.makedirs(output_directory, exist_ok=True)
    
    with open(output_path, "w", encoding="utf-8") as file_handle:
        json.dump(nuclear_plants_data, file_handle, indent=2, sort_keys=True)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_directory = "dags"
    output_filename = "thermal_plants_json.json"
    output_path = os.path.join(output_directory, output_filename)
    
    os.makedirs(output_directory, exist_ok=True)
    
    thermal_data = {
        "source": "extraction_pipeline",
        "plants": [
            {"id": 1, "name": "Facility Alpha", "capacity_mw": 500, "fuel": "natural_gas"},
            {"id": 2, "name": "Facility Beta", "capacity_mw": 350, "fuel": "biomass"}
        ]
    }
    
    with open(output_path, "w") as file_handle:
        json.dump(thermal_data, file_handle, indent=2, sort_keys=True)

@task
def staging_pipeline():
    try:
        staging_output_token = staging_input_token if isinstance(staging_input_token, dict) else {}
    except NameError:
        staging_output_token = {}
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    
    input_path = death_resources_json
    output_path = death_txt_files
    
    data = []
    try:
        with open(input_path, 'r', encoding='utf-8') as f:
            loaded = json.load(f)
            if isinstance(loaded, list):
                data = loaded
            else:
                data = [loaded]
    except (FileNotFoundError, json.JSONDecodeError, TypeError):
        data = []
    
    with open(output_path, 'w', encoding='utf-8') as f:
        for item in data:
            f.write(f"{item}\n")
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    
    with open(nuclear_plants_json, "r", encoding="utf-8") as input_file:
        data = json.load(input_file)
    
    if isinstance(data, dict):
        data = [data]
    elif not isinstance(data, list):
        data = []
    
    fieldnames = sorted(data[0].keys()) if data else []
    
    with open(nuclear_csv, "w", encoding="utf-8", newline="") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fieldnames)
        writer.writeheader()
        if data:
            writer.writerows(data)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    
    with open(thermal_plants_json, 'r', encoding='utf-8') as input_file:
        data = json.load(input_file)
    
    if isinstance(data, dict):
        data = [data]
    elif not isinstance(data, list):
        data = []
    
    rows = [item for item in data if isinstance(item, dict)]
    
    if rows:
        fieldnames = sorted(set().union(*[row.keys() for row in rows]))
        with open(thermal_plants_csv, 'w', newline='', encoding='utf-8') as output_file:
            writer = csv.DictWriter(output_file, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    else:
        with open(thermal_plants_csv, 'w', encoding='utf-8') as output_file:
            pass
    return python_task

@task
def end_global():
    _ = globals().get("completion_token", None)
    pass
    return python_task

@task
def staging_pipeline_create_death_table():
    import os
    import psycopg2
    sql_file_path = os.environ.get("INPUT_CREATE_DEATH_TABLE_SQL")
    postgres_uri = os.environ.get("CONN_POSTGRES_URI")
    if not sql_file_path or not postgres_uri:
        raise ValueError("Missing required environment variables")
    with open(sql_file_path, "r") as f:
        sql_query = f.read()
    with psycopg2.connect(postgres_uri) as conn:
        with conn.cursor() as cur:
            cur.execute(sql_query)

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    df = pd.read_csv(nuclear_csv, encoding='utf-8')
    df = df.drop_duplicates()
    df.to_csv(nuclear_clean_datas_csv, index=False, encoding='utf-8')
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "success", "task_id": "ingestion_pipeline_end"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    input_files = inputs.get("death_txt_files", [])
    raw_data_buffer = []
    imported_files_buffer = []
    for file_ref in input_files:
        content = str(file_ref)
        raw_data_buffer.append(content)
        imported_files_buffer.append(file_ref)
    outputs["death_raw_redis_key"] = raw_data_buffer
    outputs["imported_death_files_redis_key"] = imported_files_buffer
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import csv
    import os
    
    output_dir = os.path.dirname(thermal_plants_clean_csv)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    
    with open(thermal_plants_csv, 'r', encoding='utf-8', newline='') as src:
        reader = csv.reader(src)
        header = next(reader, None)
        with open(thermal_plants_clean_csv, 'w', encoding='utf-8', newline='') as dst:
            writer = csv.writer(dst)
            if header:
                writer.writerow(header)
            for row in reader:
                writer.writerow(row)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import json
    import csv
    
    raw_data = death_raw_redis_key if isinstance(death_raw_redis_key, list) else json.loads(death_raw_redis_key) if isinstance(death_raw_redis_key, str) else []
    city_geo_map = {}
    if isinstance(city_geo_loc_csv, str) and city_geo_loc_csv:
        try:
            with open(city_geo_loc_csv, 'r', encoding='utf-8') as f:
                for row in csv.DictReader(f):
                    k = row.get('city', row.get('name', ''))
                    if k: city_geo_map[k] = row
        except Exception:
            pass
    
    sql_lines = []
    for rec in sorted(raw_data, key=lambda x: str(x.get('id', ''))):
        id_v = str(rec.get('id', '')).replace("'", "''")
        date_v = str(rec.get('date', '')).replace("'", "''")
        city_v = str(rec.get('city', '')).replace("'", "''")
        cause_v = str(rec.get('cause', '')).replace("'", "''")
        geo = city_geo_map.get(city_v, {})
        lat_v = str(geo.get('lat', '')).replace("'", "''")
        lon_v = str(geo.get('lon', '')).replace("'", "''")
        sql_lines.append(f"INSERT INTO death_records (id, date, city, cause, lat, lon) VALUES ('{id_v}', '{date_v}', '{city_v}', '{cause_v}', '{lat_v}', '{lon_v}');")
    
    death_insert_sql = "\n".join(sql_lines)
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    sql_file_path = inputs.get("create_power_plant_table_sql")
    with open(sql_file_path, "r", encoding="utf-8") as f:
        sql_query = f.read()
    db_conn = integrations.get("conn_postgres")
    cursor = db_conn.cursor()
    try:
        cursor.execute(sql_query)
        db_conn.commit()
    finally:
        cursor.close()

@task
def staging_pipeline_death_emptiness_check():
    import os
    
    _input_path = globals().get('death_insert_sql')
    _status = "pass"
    _is_empty = False
    
    try:
        if isinstance(_input_path, str) and os.path.exists(_input_path):
            if os.path.getsize(_input_path) == 0:
                _is_empty = True
                _status = "warning_empty_file"
        elif _input_path is None:
            _status = "error_input_missing"
    except Exception:
        _status = "error_check_failed"
    
    death_check_token = {
        "check_name": "death_emptiness_check",
        "status": _status,
        "is_empty": _is_empty
    }
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import csv
    import os
    
    input_paths = [thermal_plants_clean_csv, nuclear_clean_datas_csv]
    output_path = plant_insert_sql
    table_name = "plants"
    all_data = []
    fieldnames = []
    
    for path in input_paths:
        if os.path.isfile(path):
            with open(path, "r", encoding="utf-8", newline="") as csvfile:
                reader = csv.DictReader(csvfile)
                if not fieldnames and reader.fieldnames:
                    fieldnames = reader.fieldnames
                for row in reader:
                    all_data.append(row)
    
    with open(output_path, "w", encoding="utf-8") as sqlfile:
        for row in all_data:
            values = []
            for col in fieldnames:
                val = row.get(col, "")
                if val is None:
                    sql_val = "NULL"
                else:
                    escaped = str(val).replace("'", "''")
                    sql_val = f"'{escaped}'"
                values.append(sql_val)
            if fieldnames:
                cols_str = ", ".join(fieldnames)
                vals_str = ", ".join(values)
                sqlfile.write(f"INSERT INTO {table_name} ({cols_str}) VALUES ({vals_str});\n")
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    from sqlalchemy import create_engine, text
    
    db_url = conn_postgres
    sql_path = death_insert_sql
    
    with open(sql_path, 'r', encoding='utf-8') as f:
        query = f.read()
    
    engine = create_engine(db_url)
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(text(query))
            trans.commit()
        except Exception:
            trans.rollback()
            raise

@task
def staging_pipeline_store_plants_in_postgres():
    if plant_insert_sql:
        cursor = conn_postgres.cursor()
        try:
            cursor.execute(plant_insert_sql)
            conn_postgres.commit()
        finally:
            cursor.close()

@task
def staging_pipeline_clean_tmp_death_files():
    import hashlib
    
    if death_raw_redis_key is None:
        raise ValueError("Input death_raw_redis_key is missing")
    if death_insert_sql is None:
        raise ValueError("Input death_insert_sql is missing")
    
    sql_content = str(death_insert_sql)
    content_checksum = hashlib.sha256(sql_content.encode('utf-8')).hexdigest()
    
    cleaned_death_state = {
        "status": "cleaned",
        "redis_key": str(death_raw_redis_key),
        "sql_checksum": content_checksum,
        "processed": True
    }
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "success", "task_id": "staging_pipeline_staging_end"}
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