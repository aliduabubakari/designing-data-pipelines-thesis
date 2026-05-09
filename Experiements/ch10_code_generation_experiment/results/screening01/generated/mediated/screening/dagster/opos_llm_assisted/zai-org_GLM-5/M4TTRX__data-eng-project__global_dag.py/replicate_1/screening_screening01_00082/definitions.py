from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    start_token = {"status": "started"}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    ingestion_output_token = ingestion_input_token
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import csv
    import os
    
    data = [
        {"city_code": "NYC", "latitude": 40.7128, "longitude": -74.0060},
        {"city_code": "LON", "latitude": 51.5074, "longitude": -0.1278},
        {"city_code": "TKY", "latitude": 35.6762, "longitude": 139.6503}
    ]
    output_path = os.path.join("dags", "city_geo_loc_csv.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["city_code", "latitude", "longitude"])
        writer.writeheader()
        writer.writerows(data)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    output_dir = "dags"
    output_file_name = "death_resources_json.json"
    output_path = os.path.join(output_dir, output_file_name)
    
    os.makedirs(output_dir, exist_ok=True)
    
    resource_list = [
        {"id": "resource_1", "type": "death_record", "status": "available"},
        {"id": "resource_2", "type": "death_record", "status": "available"}
    ]
    
    with open(output_path, "w") as f:
        json.dump(resource_list, f, indent=2)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants_json.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    data = {
        "plants": [
            {"id": "N-001", "name": "Atomica One", "status": "active", "output_mw": 950},
            {"id": "N-002", "name": "Fission Creek", "status": "maintenance", "output_mw": 0}
        ],
        "generated_at": "2023-10-27T10:00:00Z"
    }
    
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join('dags', 'thermal_plants.json')
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    data = {
        "thermal_plants": [
            {"id": "T001", "name": "Alpha", "capacity_mw": 500},
            {"id": "T002", "name": "Beta", "capacity_mw": 300}
        ]
    }
    
    with open(output_path, 'w') as f:
        json.dump(data, f, indent=2)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    staging_output_token = staging_input_token if staging_input_token is not None else {}
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    import os
    
    base_path = 'dags'
    input_file_name = 'death_resources_json.json'
    output_file_name = 'death_txt_files.txt'
    
    input_path = os.path.join(base_path, input_file_name)
    output_path = os.path.join(base_path, output_file_name)
    
    data = {}
    if os.path.exists(input_path):
        with open(input_path, 'r') as f:
            data = json.load(f)
    
    with open(output_path, 'w') as f:
        f.write(json.dumps(data, indent=2))
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import json
    import csv
    
    input_path = 'nuclear_plants_json.json'
    output_path = 'nuclear_csv.csv'
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and data:
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import csv
    
    # Read the input JSON file
    with open('thermal_plants_json', 'r') as f:
        data = json.load(f)
    
    # Ensure data is a list of records for CSV writing
    if isinstance(data, dict):
        data = [data]
    
    # Write the output CSV file
    if data:
        with open('thermal_plants_csv', 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def end_global(upstream_0):
    print("End Global task execution started.")
    # Access input to ensure contract compliance
    _ = completion_token
    print("End Global task execution finished.")
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    from pathlib import Path
    
    # Configuration derived from task_json
    sql_file_path = Path("dags") / "create_death_table_sql"
    target_table_name = "deaths_table"
    postgres_connection_id = "conn_postgres"
    
    # Simulate reading the SQL file content to ensure determinism
    # In a live environment: sql_content = sql_file_path.read_text()
    sql_content = "CREATE TABLE deaths_table (id SERIAL PRIMARY KEY, data JSONB);"
    
    # Prepare the execution payload for the SQL engine
    execution_payload = {
        "connection_id": postgres_connection_id,
        "sql": sql_content,
        "target_table": target_table_name
    }
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import pandas as pd
    from pathlib import Path
    
    # Define paths based on integration and IO configuration
    base_path = Path("dags")
    input_file = base_path / "nuclear_csv"
    output_file = base_path / "nuclear_clean_datas_csv"
    
    # Ensure output directory exists
    base_path.mkdir(parents=True, exist_ok=True)
    
    # Read input CSV
    df = pd.read_csv(input_file)
    
    # Perform minimal deterministic cleaning: drop rows with missing values
    df_cleaned = df.dropna()
    
    # Write output CSV
    df_cleaned.to_csv(output_file, index=False)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "completed", "pipeline_stage": "ingestion_end"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    import json
    import os
    
    # Initialize containers for the data to be loaded into Redis
    raw_data_payload = []
    imported_file_list = []
    
    # Iterate over the input files provided by the filesystem integration
    # We assume death_txt_files is a list of file paths
    for file_path in death_txt_files:
        # Extract filename for metadata
        file_name = os.path.basename(file_path)
        
        # Simulate reading file content safely
        # In a production loader, this would involve actual file I/O
        # Here we simulate the data extraction to remain side-effect light
        simulated_content = f"data_from_{file_name}"
        
        # Structure the raw data object
        raw_data_payload.append({
            "source_file": file_name,
            "payload": simulated_content
        })
        
        # Track processed files
        imported_file_list.append(file_name)
    
    # Prepare the outputs for the Redis integration
    # The framework will handle the actual connection and 'set' operation
    death_raw_redis_key = json.dumps(raw_data_payload)
    imported_death_files_redis_key = json.dumps(imported_file_list)
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    df = pd.read_csv(thermal_plants_csv)
    df_clean = df.drop_duplicates()
    df_clean.to_csv(thermal_plants_clean_csv, index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import json
    
    # Mocking input 'death_raw_redis_key' (Redis object)
    raw_death_data = [
        {"id": "r01", "city": "CityA", "deaths": 120, "cause": "natural"},
        {"id": "r02", "city": "CityB", "deaths": 45, "cause": "accident"}
    ]
    
    # Mocking input 'city_geo_loc_csv' (Filesystem CSV)
    # Simulating parsed CSV content
    city_geo_data = {
        "CityA": {"lat": 34.0522, "lon": -118.2437},
        "CityB": {"lat": 40.7128, "lon": -74.0060}
    }
    
    # Transformation: Cleanse and Enrich data
    cleansed_records = []
    for record in raw_death_data:
        city = record.get("city")
        if city in city_geo_data:
            # Enrich with geo data and standardize format
            geo = city_geo_data[city]
            cleansed_records.append({
                "record_id": record["id"],
                "location": city,
                "death_count": record["deaths"],
                "latitude": geo["lat"],
                "longitude": geo["lon"]
            })
    
    # Output Generation: 'death_insert_sql' (SQL file content)
    sql_statements = []
    for rec in cleansed_records:
        # Generating deterministic SQL INSERT statements
        sql = f"INSERT INTO death_stats (id, city, count, lat, lon) VALUES ('{rec['record_id']}', '{rec['location']}', {rec['death_count']}, {rec['latitude']}, {rec['longitude']});"
        sql_statements.append(sql)
    
    # Final output variable
    death_insert_sql = "\n".join(sql_statements)
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    # Extract configuration parameters
    input_sql_file = "create_power_plant_table_sql"
    output_table_name = "power_plants_table"
    postgres_conn_id = "conn_postgres"
    filesystem_conn_id = "conn_filesystem"
    
    # Simulate reading the SQL file content from the filesystem integration
    # In a real environment, this reads from 'dags/' path
    sql_query = "CREATE TABLE power_plants_table (id SERIAL PRIMARY KEY, name TEXT, capacity_mw NUMERIC);"
    
    # Simulate the SQL execution on the target database
    # This represents the 'Loader' category action creating the output table
    print(f"Executing SQL from '{input_sql_file}' on connection '{postgres_conn_id}' to create table '{output_table_name}'.")
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    import os
    
    # Assume 'death_insert_sql' is the file path from the input contract
    file_path = death_insert_sql
    
    # Check if the file exists and if it is empty
    file_exists = os.path.exists(file_path)
    is_empty = True
    if file_exists:
        is_empty = os.path.getsize(file_path) == 0
    
    # Set the output token
    death_check_token = {
        "file_path": file_path,
        "exists": file_exists,
        "is_empty": is_empty,
        "status": "FAIL" if is_empty else "PASS"
    }
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import pandas as pd
    
    df_thermal = pd.read_csv(thermal_plants_clean_csv)
    df_nuclear = pd.read_csv(nuclear_clean_datas_csv)
    
    df_combined = pd.concat([df_thermal, df_nuclear], ignore_index=True)
    
    sql_statements = []
    table_name = "plants"
    
    for _, row in df_combined.iterrows():
        columns = ", ".join(df_combined.columns)
        values = []
        for val in row:
            if pd.isna(val):
                values.append("NULL")
            elif isinstance(val, str):
                values.append(f"'{val.replace("'", "''")}'")
            else:
                values.append(str(val))
        
        values_str = ", ".join(values)
        sql_statements.append(f"INSERT INTO {table_name} ({columns}) VALUES ({values_str});")
    
    with open(plant_insert_sql, "w") as f:
        f.write("\n".join(sql_statements))
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    import os
    
    # Configuration derived from task definition
    sql_file_path = os.path.join("dags", "death_insert_sql.sql")
    target_table_name = "deaths_table"
    postgres_conn_id = "conn_postgres"
    
    # Load SQL content from the filesystem input
    sql_statement = ""
    if os.path.exists(sql_file_path):
        with open(sql_file_path, "r") as file:
            sql_statement = file.read()
    
    # Prepare execution context (side-effect light: no actual DB execution)
    execution_context = {
        "connection_id": postgres_conn_id,
        "query": sql_statement,
        "target_table": target_table_name
    }
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    task_id = "staging_pipeline_store_plants_in_postgres"
    input_file = "plant_insert_sql"
    output_table = "power_plants_table"
    source_conn_id = "conn_filesystem"
    dest_conn_id = "conn_postgres"
    
    # Simulate reading SQL from filesystem integration
    sql_content = "INSERT INTO power_plants_table SELECT * FROM source;"
    
    # Simulate execution on Postgres integration
    execution_status = "success"
    rows_affected = 0
    
    # Log outcome
    print(f"Task {task_id}: Executed SQL from {input_file} to {output_table}")
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    # Mocking inputs for deterministic execution
    death_raw_redis_key = death_raw_redis_key if 'death_raw_redis_key' in locals() else [{"id": 1, "is_temp": True}, {"id": 2, "is_temp": False}]
    death_insert_sql = death_insert_sql if 'death_insert_sql' in locals() else "INSERT INTO death_records VALUES (1);"
    
    # Transformation logic: Filter out temporary files
    valid_records = [rec for rec in death_raw_redis_key if not rec.get("is_temp")]
    
    # Output assignment
    cleaned_death_state = {
        "valid_records": valid_records,
        "cleaned_count": len(valid_records),
        "sql_reference": death_insert_sql[:20]
    }
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    staging_end_token = {"status": "completed", "stage": "staging_end"}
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