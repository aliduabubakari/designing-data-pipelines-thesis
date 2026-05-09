from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    import json
    outputs = {"start_token": json.dumps({"status": "started", "timestamp": "2025-01-01T00:00:00Z"})}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    # Access input token
    input_data = globals().get('ingestion_input_token', {})
    
    # Process data (deterministic transformation)
    output_data = {
        "status": "processed",
        "original": input_data,
        "pipeline": "ingestion_pipeline"
    }
    
    # Set output token
    globals()['ingestion_output_token'] = output_data
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import json
    import csv
    import os
    
    output_path = os.path.join("dags", "city_geo_loc_csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    data = [{"city_code": "NYC", "latitude": 40.7128, "longitude": -74.0060}]
    
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["city_code", "latitude", "longitude"])
        writer.writeheader()
        writer.writerows(data)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    output_dir = "/mnt/data/dags"
    os.makedirs(output_dir, exist_ok=True)
    
    death_resources = [
        {"resource_type": "death_certificate", "source": "vital_records", "format": "pdf"},
        {"resource_type": "death_index", "source": "national_archive", "format": "csv"},
        {"resource_type": "obituary", "source": "newspaper_db", "format": "text"}
    ]
    
    output_path = os.path.join(output_dir, "death_resources_json")
    with open(output_path, "w") as f:
        json.dump(death_resources, f)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants_json")
    data = []
    with open(output_path, "w") as f:
        json.dump(data, f)
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "thermal_plants_json")
    data = []
    with open(output_path, "w") as f:
        json.dump(data, f)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    # Access input token
    input_data = staging_input_token
    
    # Simple deterministic transformation
    output_data = {"processed": True, "input_received": input_data is not None}
    
    # Set output token
    staging_output_token = output_data
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    import os
    
    input_path = os.path.join("dags", "death_resources_json")
    output_path = os.path.join("dags", "death_txt_files")
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    with open(output_path, "w") as f:
        f.write(json.dumps(data))
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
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
            writer = csv.writer(f)
            writer.writerow([])
    else:
        fieldnames = list(data[0].keys())
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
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
        fieldnames = sorted(records[0].keys())
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)
    return python_task

@op
def end_global(upstream_0):
    # Access the input
    completion_token = kwargs['completion_token']
    
    # No output needed - this is an end task
    # Simply pass through or log the completion token
    print(f"Global workflow completed with token: {completion_token}")
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    import json
    import os
    
    task = json.loads(os.environ["TASK_JSON"])
    io_contract = task["io_contract"]
    inputs = io_contract["inputs"]
    outputs = io_contract["outputs"]
    integrations = task["integration_details"]
    conn_filesystem = next(i for i in integrations if i["id"] == "conn_filesystem")
    conn_postgres = next(i for i in integrations if i["id"] == "conn_postgres")
    create_death_table_sql_input = next(i for i in inputs if i["name"] == "create_death_table_sql")
    deaths_table_output = next(o for o in outputs if o["name"] == "deaths_table")
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import pandas as pd
    import numpy as np
    
    input_path = "/dags/nuclear_csv"
    output_path = "/dags/nuclear_clean_datas_csv"
    
    df = pd.read_csv(input_path)
    df.replace([np.inf, -np.inf], np.nan, inplace=True)
    df.dropna(inplace=True)
    df.to_csv(output_path, index=False)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    # Generate a deterministic ingestion end token
    ingestion_end_token = {"status": "completed", "timestamp": "2025-01-01T00:00:00Z", "message": "Ingestion pipeline ended"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    # Read input file paths from context
    input_files = context.get("death_txt_files", [])
    if isinstance(input_files, str):
        input_files = [input_files]
    
    # Track processed files
    processed_files = []
    death_records = []
    
    for file_path in input_files:
        try:
            with open(file_path, 'r') as f:
                content = f.read()
            death_records.append(content)
            processed_files.append(file_path)
        except Exception:
            pass
    
    # Store results in Redis via context outputs
    context["death_raw_redis_key"] = death_records
    context["imported_death_files_redis_key"] = processed_files
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    import os
    
    input_path = os.path.join("dags", "thermal_plants_csv")
    output_path = os.path.join("dags", "thermal_plants_clean_csv")
    
    df = pd.read_csv(input_path)
    df = df.dropna()
    df.to_csv(output_path, index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    # Read raw death data from Redis
    death_raw = redis_client.get("death_raw_redis_key")
    death_data = json.loads(death_raw) if death_raw else []
    
    # Read city geo location CSV
    with open("dags/city_geo_loc_csv", "r") as f:
        reader = csv.DictReader(f)
        city_geo = {row["city"]: {"lat": row["lat"], "lon": row["lon"]} for row in reader}
    
    # Cleanse and enrich death data
    cleansed = []
    for record in death_data:
        if record.get("city") in city_geo:
            record["lat"] = city_geo[record["city"]]["lat"]
            record["lon"] = city_geo[record["city"]]["lon"]
        cleansed.append(record)
    
    # Generate SQL insert statements
    sql_lines = []
    for record in cleansed:
        columns = ", ".join(record.keys())
        values = ", ".join(f"'{v}'" for v in record.values())
        sql_lines.append(f"INSERT INTO deaths ({columns}) VALUES ({values});")
    
    # Write SQL output
    with open("dags/death_insert_sql", "w") as f:
        f.write("\n".join(sql_lines))
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    # Read SQL file from filesystem
    with open('/dags/create_power_plant_table_sql', 'r') as f:
        sql_content = f.read()
    
    # Execute SQL in Postgres
    import psycopg2
    conn = psycopg2.connect(host='conn_postgres')
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(sql_content)
    cur.close()
    conn.close()
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    import json
    import os
    
    # Deterministic path resolution
    base_path = os.environ.get("AIRFLOW_CTX_DAGS_FOLDER", "/opt/airflow/dags")
    sql_path = os.path.join(base_path, "death_insert_sql")
    
    # Read SQL file
    with open(sql_path, "r") as f:
        sql_content = f.read()
    
    # Check emptiness
    is_empty = len(sql_content.strip()) == 0
    
    # Build deterministic output
    result = {
        "check": "death_emptiness",
        "file": "death_insert_sql",
        "is_empty": is_empty,
        "sql_length": len(sql_content),
        "status": "empty" if is_empty else "non_empty"
    }
    
    # Output as JSON string (side-effect light)
    output = json.dumps(result, sort_keys=True)
    print(output)
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import os
    import pandas as pd
    
    thermal = pd.read_csv(os.environ['THERMAL_PLANTS_CLEAN_CSV'])
    nuclear = pd.read_csv(os.environ['NUCLEAR_CLEAN_DATAS_CSV'])
    combined = pd.concat([thermal, nuclear], ignore_index=True)
    lines = []
    for _, row in combined.iterrows():
        vals = ", ".join(f"'{str(v).replace(chr(39), chr(39)+chr(39))}'" if isinstance(v, str) else str(v) for v in row)
        lines.append(f"INSERT INTO plant ({', '.join(combined.columns)}) VALUES ({vals});")
    with open(os.environ['PLANT_INSERT_SQL'], 'w') as f:
        f.write('\n'.join(lines))
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    import os
    import psycopg2
    
    sql_path = os.path.join("dags", "death_insert_sql")
    with open(sql_path, "r") as f:
        sql = f.read()
    
    conn = psycopg2.connect("")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    import os
    import json
    
    # Load the SQL file from the filesystem integration
    sql_file_path = os.path.join("dags", "plant_insert_sql")
    with open(sql_file_path, "r") as f:
        sql_statement = f.read()
    
    # Store the SQL statement for execution against conn_postgres
    # The actual execution will be handled by the orchestration framework
    task_output = {"sql": sql_statement, "target_table": "power_plants_table", "connection_id": "conn_postgres"}
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    # Access task parameters and integrations
    task_params = context.get('params', {})
    integrations = context.get('integrations', {})
    
    # Get Redis connection details
    redis_conn = integrations.get('conn_redis', {})
    redis_host = redis_conn.get('host', 'localhost')
    redis_port = redis_conn.get('port', 6379)
    
    # Get filesystem connection details
    fs_conn = integrations.get('conn_filesystem', {})
    base_path = fs_conn.get('base_path', 'dags')
    
    # Get input references
    death_raw_redis_key = task_params.get('death_raw_redis_key', 'death_raw_data')
    death_insert_sql = task_params.get('death_insert_sql', 'death_insert.sql')
    
    # Initialize output
    cleaned_death_state = {
        'status': 'completed',
        'files_cleaned': [],
        'redis_key_cleared': False
    }
    
    # Return deterministic output
    output = {
        'cleaned_death_state': cleaned_death_state
    }
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    import json
    output = {"staging_end_token": "staging_pipeline_complete"}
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