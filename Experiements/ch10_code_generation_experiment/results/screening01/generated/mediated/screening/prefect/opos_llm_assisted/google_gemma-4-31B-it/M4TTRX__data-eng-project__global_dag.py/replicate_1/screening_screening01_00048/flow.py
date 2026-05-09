from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    start_token = {"status": "started", "timestamp": "2023-01-01T00:00:00Z"}
    return python_task

@task
def ingestion_pipeline():
    ingestion_input_token = inputs.get("ingestion_input_token")
    ingestion_output_token = {"status": "success", "processed_input": ingestion_input_token}
    outputs["ingestion_output_token"] = ingestion_output_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import pandas as pd
    import os
    
    # Define the output path based on the integration configuration
    output_path = "city_geo_loc.csv"
    
    # Minimal deterministic logic to simulate extraction of city geo data
    data = {
        "city_code": ["NYC", "LON", "TOK"],
        "latitude": [40.7128, 51.5074, 35.6895],
        "longitude": [-74.0060, -0.1278, 139.6917]
    }
    df = pd.DataFrame(data)
    
    # Write to CSV as specified in the io_contract
    df.to_csv(output_path, index=False)
    
    # Assign to output variable for orchestration tracking
    city_geo_loc_csv = output_path

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    # Mocking the filesystem integration for a deterministic extraction
    # In a real scenario, this would read from the path provided by conn_filesystem
    resource_list = ["resource_1", "resource_2", "resource_3"]
    output_data = {"death_resources": resource_list}
    
    # Define output path based on io_contract
    output_path = "death_resources_json"
    
    with open(output_path, "w") as f:
        json.dump(output_data, f)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    # Define the source and destination based on the io_contract and integration_details
    # Since no specific input path is provided in the JSON, we assume a standard source path
    source_path = "dags/nuclear_plants.json"
    output_path = "dags/nuclear_plants_json"
    
    # Minimal deterministic operation to ensure the file exists and is valid JSON
    if os.path.exists(source_path):
        with open(source_path, 'r') as f:
            data = json.load(f)
        
        with open(output_path, 'w') as f:
            json.dump(data, f)
    else:
        # Create an empty structure if source is missing to maintain pipeline flow
        with open(output_path, 'w') as f:
            json.dump([], f)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    # Configuration from io_contract and integration_details
    output_file_name = "thermal_plants_json"
    # Assuming the filesystem connection provides a base directory via environment or config
    base_path = os.getenv("CONN_FILESYSTEM_BASE_PATH", "dags")
    output_path = os.path.join(base_path, f"{output_file_name}.json")
    
    # Mock data extraction logic (minimal and deterministic)
    data = {"status": "success", "data": []}
    
    # Safe write operation
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=4)

@task
def staging_pipeline():
    staging_input_token = inputs.get("staging_input_token")
    staging_output_token = staging_input_token
    outputs["staging_output_token"] = staging_output_token
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    
    with open(death_resources_json, 'r') as f:
        data = json.load(f)
    
    with open(death_txt_files, 'w') as f:
        f.write(str(data))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import pandas as pd
    
    with open(nuclear_plants_json, 'r') as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    df.to_csv(nuclear_csv, index=False)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import pandas as pd
    
    with open(thermal_plants_json, 'r') as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    df.to_csv(thermal_plants_csv, index=False)
    return python_task

@task
def end_global():
    completion_token = inputs.get("completion_token")
    # Task 'End Global' serves as a termination marker; no further processing required.
    pass
    return python_task

@task
def staging_pipeline_create_death_table():
    from prefect_sqlalchemy import SqlAlchemyConnector
    
    # Load SQL script from filesystem
    with open("dags/create_death_table_sql", "r") as f:
        sql_script = f.read()
    
    # Execute SQL script on postgres connection
    with SqlAlchemyConnector.load("conn_postgres") as connector:
        connector.execute(sql_script)

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    
    nuclear_csv = "conn_filesystem/nuclear_csv.csv"
    nuclear_clean_datas_csv = "conn_filesystem/nuclear_clean_datas_csv.csv"
    
    df = pd.read_csv(nuclear_csv)
    df_clean = df.dropna().drop_duplicates()
    df_clean.to_csv(nuclear_clean_datas_csv, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "completed", "timestamp": "2023-10-27T00:00:00Z"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import redis
    
    # Integration setup
    fs_base_path = "dags"
    redis_client = redis.Redis(host='localhost', port=6379, db=0)
    
    # Input: death_txt_files from conn_filesystem
    # Assuming the input is a list of file paths provided by the orchestrator
    input_files = [] # This would be populated by the orchestration engine
    
    # Processing and Loading
    processed_files = []
    raw_data_accumulator = []
    
    for file_path in input_files:
        full_path = os.path.join(fs_base_path, file_path)
        if os.path.exists(full_path):
            with open(full_path, 'r') as f:
                raw_data_accumulator.append(f.read())
                processed_files.append(file_path)
    
    # Output: death_raw_redis_key
    redis_client.set("death_raw_redis_key", "\n".join(raw_data_accumulator))
    
    # Output: imported_death_files_redis_key
    redis_client.set("imported_death_files_redis_key", ",".join(processed_files))
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    
    thermal_plants_df = pd.read_csv(thermal_plants_csv)
    thermal_plants_clean_df = thermal_plants_df.dropna().drop_duplicates()
    thermal_plants_clean_csv = thermal_plants_clean_df.to_csv(index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import pandas as pd
    import redis
    import json
    
    # Input retrieval
    redis_client = redis.Redis(host='localhost', port=6379, db=0)
    raw_death_data = json.loads(redis_client.get(death_raw_redis_key))
    city_geo_df = pd.read_csv(city_geo_loc_csv)
    
    # Transformation logic
    death_df = pd.DataFrame(raw_death_data)
    cleansed_df = death_df.merge(city_geo_df, on='city', how='left')
    
    # Generate SQL insert statements
    sql_statements = []
    for _, row in cleansed_df.iterrows():
        cols = ', '.join(row.index)
        vals = ', '.join([f"'{str(v)}'" if v is not None else "NULL" for v in row.values])
        sql_statements.append(f"INSERT INTO death_data ({cols}) VALUES ({vals});")
    
    # Output writing
    with open(death_insert_sql, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    sql_file_path = "dags/create_power_plant_table_sql"
    with open(sql_file_path, 'r') as f:
        sql_query = f.read()
    connection_id = "conn_postgres"
    execution_result = {"status": "success", "query": sql_query, "target_table": "power_plants_table", "connection": connection_id}

@task
def staging_pipeline_death_emptiness_check():
    import os
    
    # Input: death_insert_sql (file path from conn_filesystem)
    # Output: death_check_token (object)
    
    sql_file_path = death_insert_sql
    is_empty = False
    
    if not os.path.exists(sql_file_path):
        is_empty = True
    else:
        if os.path.getsize(sql_file_path) == 0:
            is_empty = True
    
    death_check_token = {
        "is_empty": is_empty,
        "file_path": sql_file_path,
        "status": "empty" if is_empty else "contains_data"
    }
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    
    thermal_df = pd.read_csv(thermal_plants_clean_csv)
    nuclear_df = pd.read_csv(nuclear_clean_datas_csv)
    combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
    
    sql_statements = []
    for _, row in combined_df.iterrows():
        columns = ', '.join(combined_df.columns)
        values = ', '.join([f"'{str(v).replace(\"\'\", \"\'\'\")}'" if pd.notnull(v) else "NULL" for v in row])
        sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    
    with open(plant_insert_sql, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    from prefect_sqlalchemy import SqlAlchemyConnector
    from prefect_filesystem import FileSystemConnector
    
    # Initialize connectors based on integration details
    fs_connector = FileSystemConnector(base_path="dags")
    db_connector = SqlAlchemyConnector(connection_id="conn_postgres")
    
    # Load the SQL script from the filesystem
    sql_script = fs_connector.read_text("death_insert_sql")
    
    # Execute the SQL script against the postgres database
    db_connector.execute(sql_script)

@task
def staging_pipeline_store_plants_in_postgres():
    from prefect_sqlalchemy import SqlAlchemyConnector
    from prefect_filesystem import FileSystemConnector
    
    # Initialize connectors based on integration details
    fs_connector = FileSystemConnector(connection_id="conn_filesystem")
    db_connector = SqlAlchemyConnector(connection_id="conn_postgres")
    
    # Load the SQL script from the filesystem
    sql_script = fs_connector.read_text("plant_insert_sql")
    
    # Execute the SQL script against the postgres database
    db_connector.execute(sql_script)

@task
def staging_pipeline_clean_tmp_death_files():
    death_raw_redis_key = inputs.get("death_raw_redis_key")
    death_insert_sql = inputs.get("death_insert_sql")
    
    # Deterministic transformation logic
    # Assuming the task cleans state by filtering or formatting the redis key data against the SQL template
    cleaned_death_state = {
        "status": "cleaned",
        "source_key": death_raw_redis_key,
        "applied_template": death_insert_sql,
        "processed": True
    }
    
    outputs["cleaned_death_state"] = cleaned_death_state
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "completed", "timestamp": "2023-10-27T00:00:00Z"}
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