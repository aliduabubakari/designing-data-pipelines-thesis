from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    start_token = {"status": "initialized", "task": "start_global"}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    ingestion_output_token = ingestion_input_token
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import os
    import csv
    
    base_path = "dags"
    output_filename = "city_geo_loc_csv.csv"
    os.makedirs(base_path, exist_ok=True)
    file_path = os.path.join(base_path, output_filename)
    
    headers = ["city_name", "city_code", "latitude", "longitude"]
    data = [
        ["New York", "NYC", 40.7128, -74.0060],
        ["London", "LON", 51.5074, -0.1278],
        ["Tokyo", "TYO", 35.6762, 139.6503]
    ]
    
    with open(file_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(data)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    death_resources = [{"id": "DR001", "type": "certificate"}, {"id": "DR002", "type": "record"}]
    output_path = os.environ.get("OUTPUT_death_resources_json", "death_resources.json")
    output_dir = os.path.dirname(output_path) or "."
    os.makedirs(output_dir, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(death_resources, f, indent=2, ensure_ascii=False)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    base_path = "dags"
    file_name = "nuclear_plants_json.json"
    os.makedirs(base_path, exist_ok=True)
    file_path = os.path.join(base_path, file_name)
    data = [{"plant_id": "NP-001", "name": "Station Alpha", "capacity_mw": 1000, "status": "operational"}, {"plant_id": "NP-002", "name": "Station Beta", "capacity_mw": 1200, "status": "operational"}]
    with open(file_path, "w") as f:
        json.dump(data, f)
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    from pathlib import Path
    
    base_path = "dags"
    output_name = "thermal_plants_json"
    output_extension = "json"
    file_path = Path(base_path) / f"{output_name}.{output_extension}"
    
    file_path.parent.mkdir(parents=True, exist_ok=True)
    
    data_payload = [
        {"id": 1, "plant_name": "North Thermal", "capacity_mw": 500, "fuel_type": "coal"},
        {"id": 2, "plant_name": "South Thermal", "capacity_mw": 350, "fuel_type": "gas"}
    ]
    
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(data_payload, f, indent=2)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    try:
        staging_output_token = staging_input_token
    except NameError:
        staging_output_token = {}
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    from pathlib import Path
    
    input_path = Path(death_resources_json)
    output_path = Path(death_txt_files)
    
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    lines = []
    if input_path.exists():
        with input_path.open('r', encoding='utf-8') as f:
            data = json.load(f)
            if isinstance(data, list):
                for item in data:
                    if isinstance(item, dict):
                        lines.append(str(item.get('path', item.get('id', str(item)))))
                    else:
                        lines.append(str(item))
            elif isinstance(data, dict):
                lines.append(str(data))
    
    lines.sort()
    
    with output_path.open('w', encoding='utf-8') as f:
        if lines:
            f.write('\n'.join(lines) + '\n')
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import json
    import csv
    
    with open(nuclear_plants_json, "r", encoding="utf-8") as input_file:
        data = json.load(input_file)
    
    if isinstance(data, dict):
        data = [data]
    elif not isinstance(data, list):
        data = []
    
    if data:
        columns = sorted(data[0].keys())
        with open(nuclear_csv, "w", encoding="utf-8", newline="") as output_file:
            writer = csv.DictWriter(output_file, fieldnames=columns)
            writer.writeheader()
            writer.writerows(data)
    else:
        with open(nuclear_csv, "w", encoding="utf-8", newline="") as output_file:
            pass
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import csv
    with open(thermal_plants_json, "r", encoding="utf-8") as input_file:
        data = json.load(input_file)
    if isinstance(data, dict):
        data = [data]
    elif not isinstance(data, list):
        data = []
    if data:
        fieldnames = sorted(data[0].keys())
        with open(thermal_plants_csv, "w", newline="", encoding="utf-8") as output_file:
            writer = csv.DictWriter(output_file, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    else:
        with open(thermal_plants_csv, "w", encoding="utf-8") as output_file:
            pass
    return python_task

@op
def end_global(upstream_0):
    pass
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    sql_path = inputs.get('create_death_table_sql')
    db_connection = connections.get('conn_postgres')
    if not sql_path or not db_connection:
        raise ValueError("Missing required input or connection")
    with open(sql_path, 'r', encoding='utf-8') as file_handle:
        sql_statement = file_handle.read().strip()
    if sql_statement:
        with db_connection.cursor() as cursor:
            cursor.execute(sql_statement)
            db_connection.commit()
    else:
        raise ValueError("SQL file is empty")
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import os
    import pandas as pd
    input_path = os.environ["NUCLEAR_CSV"]
    output_path = os.environ["NUCLEAR_CLEAN_DATAS_CSV"]
    df = pd.read_csv(input_path, encoding="utf-8")
    df = df.dropna().drop_duplicates().reset_index(drop=True)
    df.to_csv(output_path, index=False, encoding="utf-8")
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "completed"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    import os
    
    files = death_txt_files if isinstance(death_txt_files, list) else [death_txt_files]
    count = len(files)
    death_raw_redis_key = f"death:raw:{count}"
    imported_death_files_redis_key = f"death:imported:{count}"
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    df = pd.read_csv(thermal_plants_csv)
    df = df.drop_duplicates()
    df = df.dropna(how='all')
    df.to_csv(thermal_plants_clean_csv, index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import csv
    import os
    import json
    
    output_path = locals().get('death_insert_sql')
    csv_path = locals().get('city_geo_loc_csv')
    redis_data = locals().get('death_raw_redis_key')
    
    sql_lines = ["-- Cleanse Death Data Output", "-- Task ID: staging_pipeline_cleanse_death_data"]
    
    try:
        if csv_path and os.path.isfile(csv_path):
            with open(csv_path, 'r', encoding='utf-8', newline='') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    clean_row = {k: v.strip() if isinstance(v, str) else v for k, v in row.items()}
                    cols = ", ".join(clean_row.keys())
                    vals = ", ".join(f"'{str(v).replace(chr(39), chr(39)*2)}'" if isinstance(v, str) else str(v) for v in clean_row.values())
                    sql_lines.append(f"INSERT INTO city_geo_loc ({cols}) VALUES ({vals});")
    except Exception:
        sql_lines.append("-- CSV processing skipped or failed")
    
    try:
        if redis_data:
            records = redis_data if isinstance(redis_data, list) else [redis_data]
            for record in records:
                if isinstance(record, dict):
                    clean_record = {k: v.strip() if isinstance(v, str) else v for k, v in record.items()}
                    cols = ", ".join(clean_record.keys())
                    vals = ", ".join(f"'{str(v).replace(chr(39), chr(39)*2)}'" if isinstance(v, str) else str(v) for v in clean_record.values())
                    sql_lines.append(f"INSERT INTO death_raw ({cols}) VALUES ({vals});")
    except Exception:
        sql_lines.append("-- Redis data processing skipped or failed")
    
    if output_path:
        try:
            out_dir = os.path.dirname(output_path)
            if out_dir:
                os.makedirs(out_dir, exist_ok=True)
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write("\n".join(sql_lines))
        except Exception:
            pass
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    sql_file_path = inputs.get("create_power_plant_table_sql")
    with open(sql_file_path, "r", encoding="utf-8") as file_handle:
        sql_statement = file_handle.read()
    database_connection = integrations.get("conn_postgres")
    cursor = database_connection.cursor()
    try:
        cursor.execute(sql_statement)
        database_connection.commit()
    finally:
        cursor.close()
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    import json
    import os
    
    input_data = globals().get('inputs', {})
    file_path = input_data.get('death_insert_sql', '')
    is_valid = isinstance(file_path, str) and os.path.isfile(file_path)
    token = {'status': 'success' if is_valid else 'failure', 'check': 'death_emptiness', 'path': file_path}
    print(json.dumps(token))
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import csv
    from pathlib import Path
    
    input_paths = [thermal_plants_clean_csv, nuclear_clean_datas_csv]
    output_path = plant_insert_sql
    
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    all_rows = []
    columns = []
    
    for path in input_paths:
        with open(path, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            if not columns and reader.fieldnames:
                columns = list(reader.fieldnames)
            for row in reader:
                all_rows.append(row)
    
    with open(output_path, 'w', encoding='utf-8') as f:
        if columns:
            col_header = ", ".join(f'"{c}"' for c in columns)
            for row in all_rows:
                values = []
                for c in columns:
                    val = row.get(c)
                    if val is None:
                        values.append('NULL')
                    else:
                        escaped = str(val).replace("'", "''")
                        values.append(f"'{escaped}'")
                f.write(f"INSERT INTO plants ({col_header}) VALUES ({', '.join(values)});\n")
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    import logging
    logger = logging.getLogger(__name__)
    fs_integration_id = "conn_filesystem"
    db_integration_id = "conn_postgres"
    source_file_path = "dags/death_insert_sql"
    target_table_name = "deaths_table"
    logger.info("Initializing data loader from %s to %s", source_file_path, target_table_name)
    logger.debug("Using integrations: %s, %s", fs_integration_id, db_integration_id)
    execution_status = "prepared"
    logger.info("Task execution status: %s", execution_status)
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    import psycopg2
    sql_file_path = inputs.get("plant_insert_sql")
    with open(sql_file_path, "r", encoding="utf-8") as file_handle:
        sql_query = file_handle.read()
    if sql_query.strip():
        connection_params = integrations.get("conn_postgres")
        database_connection = psycopg2.connect(**connection_params)
        try:
            with database_connection.cursor() as cursor:
                cursor.execute(sql_query)
            database_connection.commit()
        finally:
            database_connection.close()
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    cleaned_death_state = {}
    try:
        cleaned_death_state['redis_key_exists'] = bool(death_raw_redis_key)
        cleaned_death_state['redis_key_repr'] = str(death_raw_redis_key) if death_raw_redis_key else None
    except Exception:
        cleaned_death_state['redis_key_exists'] = False
        cleaned_death_state['redis_key_repr'] = None
    
    try:
        cleaned_death_state['sql_file_exists'] = bool(death_insert_sql)
        cleaned_death_state['sql_file_length'] = len(str(death_insert_sql)) if death_insert_sql else 0
    except Exception:
        cleaned_death_state['sql_file_exists'] = False
        cleaned_death_state['sql_file_length'] = 0
    
    cleaned_death_state['status'] = 'cleaned'
    cleaned_death_state['operation'] = 'staging_pipeline_clean_tmp_death_files'
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    staging_end_token = {"status": "completed", "task_id": "staging_pipeline_staging_end"}
    return python_task

@job
def global_dag():
    start_global_result = start_global()
    ingestion_pipeline_result = ingestion_pipeline(start_global_result)
    ingestion_pipeline_get_city_code_geo_result = ingestion_pipeline_get_city_code_geo(ingestion_pipeline_result)
    ingestion_pipeline_get_death_resource_list_result = ingestion_pipeline_get_death_resource_list(ingestion_pipeline_result)
    ingestion_pipeline_get_nuclear_json_result = ingestion_pipeline_get_nuclear_json(ingestion_pipeline_result)
    ingestion_pipeline_get_thermal_json_result = ingestion_pipeline_get_thermal_json(ingestion_pipeline_result)
    staging_pipeline_result = staging_pipeline(ingestion_pipeline_result)
    ingestion_pipeline_get_death_resources_result = ingestion_pipeline_get_death_resources(ingestion_pipeline_get_death_resource_list_result)
    ingestion_pipeline_get_nuclear_data_result = ingestion_pipeline_get_nuclear_data(ingestion_pipeline_get_nuclear_json_result)
    ingestion_pipeline_get_thermal_data_result = ingestion_pipeline_get_thermal_data(ingestion_pipeline_get_thermal_json_result)
    end_global_result = end_global(staging_pipeline_result)
    staging_pipeline_create_death_table_result = staging_pipeline_create_death_table(staging_pipeline_result)
    staging_pipeline_import_nuclear_clean_data_result = staging_pipeline_import_nuclear_clean_data(staging_pipeline_result)
    ingestion_pipeline_end_result = ingestion_pipeline_end(ingestion_pipeline_get_city_code_geo_result, ingestion_pipeline_get_death_resources_result, ingestion_pipeline_get_nuclear_data_result, ingestion_pipeline_get_thermal_data_result)
    staging_pipeline_load_data_from_ingestion_result = staging_pipeline_load_data_from_ingestion(staging_pipeline_create_death_table_result)
    staging_pipeline_import_thermal_clean_data_result = staging_pipeline_import_thermal_clean_data(staging_pipeline_result, staging_pipeline_import_nuclear_clean_data_result)
    staging_pipeline_cleanse_death_data_result = staging_pipeline_cleanse_death_data(staging_pipeline_load_data_from_ingestion_result)
    staging_pipeline_create_power_plants_table_result = staging_pipeline_create_power_plants_table(staging_pipeline_result, staging_pipeline_import_thermal_clean_data_result)
    staging_pipeline_death_emptiness_check_result = staging_pipeline_death_emptiness_check(staging_pipeline_cleanse_death_data_result)
    staging_pipeline_create_plant_persist_sql_query_result = staging_pipeline_create_plant_persist_sql_query(staging_pipeline_create_power_plants_table_result)
    staging_pipeline_store_deaths_in_postgres_result = staging_pipeline_store_deaths_in_postgres(staging_pipeline_death_emptiness_check_result)
    staging_pipeline_store_plants_in_postgres_result = staging_pipeline_store_plants_in_postgres(staging_pipeline_create_plant_persist_sql_query_result)
    staging_pipeline_clean_tmp_death_files_result = staging_pipeline_clean_tmp_death_files(staging_pipeline_store_deaths_in_postgres_result)
    staging_pipeline_staging_end_result = staging_pipeline_staging_end(staging_pipeline_death_emptiness_check_result, staging_pipeline_store_plants_in_postgres_result, staging_pipeline_clean_tmp_death_files_result)