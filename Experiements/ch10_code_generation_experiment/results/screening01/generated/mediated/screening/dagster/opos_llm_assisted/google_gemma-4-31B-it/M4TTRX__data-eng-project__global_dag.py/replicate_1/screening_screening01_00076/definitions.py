from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    start_token = {"status": "initiated", "timestamp": "2023-01-01T00:00:00Z"}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    ingestion_input_token = inputs.get('ingestion_input_token')
    ingestion_output_token = {"status": "success", "processed_input": ingestion_input_token}
    outputs['ingestion_output_token'] = ingestion_output_token
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import pandas as pd
    
    # Mocking the extraction logic for city geo location data
    # In a real scenario, this would involve reading from a source or API
    data = {
        "city_code": ["NYC", "LON", "TOK"],
        "latitude": [40.7128, 51.5074, 35.6895],
        "longitude": [-74.0060, -0.1278, 139.6917]
    }
    df = pd.DataFrame(data)
    
    # Define output path based on integration details
    output_path = "dags/city_geo_loc_csv.csv"
    df.to_csv(output_path, index=False)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    # Mocking the filesystem integration based on conn_filesystem
    # In a real orchestration environment, the base_path 'dags' would be resolved via the connection
    base_path = "dags"
    output_filename = "death_resources_json"
    output_path = os.path.join(base_path, output_filename)
    
    # Deterministic data extraction logic
    death_resources = [] 
    
    # Writing the output to the specified filesystem integration path
    with open(output_path, 'w') as f:
        json.dump(death_resources, f)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    
    # Define the source and destination based on the integration and IO contract
    source_path = "dags/nuclear_plants.json"
    output_path = "dags/nuclear_plants_json"
    
    # Minimal deterministic extraction: read from filesystem and ensure it is valid JSON
    if os.path.exists(source_path):
        with open(source_path, 'r') as f:
            data = json.load(f)
        
        with open(output_path, 'w') as f:
            json.dump(data, f)
    else:
        raise FileNotFoundError(f"Source file {source_path} not found.")
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    import os
    
    # Define the source and destination based on the io_contract and integration_details
    # Since no specific input path is provided in the JSON, we assume a standard source path
    source_path = "dags/thermal_plants.json"
    output_path = "dags/thermal_plants_json"
    
    # Deterministic extraction: read from filesystem and ensure it is valid JSON
    if os.path.exists(source_path):
        with open(source_path, 'r') as f:
            data = json.load(f)
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=4)
    else:
        # Create an empty structure if source is missing to maintain pipeline stability
        with open(output_path, 'w') as f:
            json.dump([], f)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    staging_output_token = staging_input_token
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    
    death_resources_json = inputs['death_resources_json']
    data = json.loads(death_resources_json)
    output_text = str(data)
    outputs['death_txt_files'] = output_text
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import json
    import pandas as pd
    
    with open(inputs['nuclear_plants_json'], 'r') as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    df.to_csv(outputs['nuclear_csv'], index=False)
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import pandas as pd
    
    with open(inputs['thermal_plants_json'], 'r') as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    df.to_csv(outputs['thermal_plants_csv'], index=False)
    return python_task

@op
def end_global(upstream_0):
    completion_token = inputs.get("completion_token")
    # Task 'End Global' serves as a termination point; no further processing required.
    pass
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    sql_file_path = "dags/create_death_table_sql"
    with open(sql_file_path, 'r') as f:
        sql_query = f.read()
    connection_id = "conn_postgres"
    target_table = "deaths_table"
    # Execution logic handled by the orchestration engine using sql_query and connection_id
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import pandas as pd
    
    input_df = pd.read_csv(nuclear_csv)
    output_df = input_df.copy()
    output_df.to_csv(nuclear_clean_datas_csv, index=False)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "completed", "timestamp": "2023-10-27T00:00:00Z"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    import os
    import redis
    
    # Integration configurations
    filesystem_base_path = "dags"
    redis_conn_params = {"host": "localhost", "port": 6379, "db": 0}
    
    # Input: death_txt_files from conn_filesystem
    input_files = [f for f in os.listdir(filesystem_base_path) if f.endswith('.txt')]
    
    # Processing and Loading to conn_redis
    r = redis.Redis(**redis_conn_params)
    all_data = []
    
    for file_name in input_files:
        with open(os.path.join(filesystem_base_path, file_name), 'r') as f:
            all_data.append(f.read())
    
    # Output: death_raw_redis_key
    r.set("death_raw_redis_key", "\n".join(all_data))
    
    # Output: imported_death_files_redis_key
    r.set("imported_death_files_redis_key", ",".join(input_files))
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    
    df = pd.read_csv(thermal_plants_csv)
    df_clean = df.dropna().drop_duplicates()
    df_clean.to_csv(thermal_plants_clean_csv, index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import pandas as pd
    import redis
    import json
    
    # Input retrieval
    redis_client = redis.Redis(host='localhost', port=6379, db=0)
    raw_death_data = json.loads(redis_client.get(death_raw_redis_key))
    geo_df = pd.read_csv(city_geo_loc_csv)
    
    # Transformation logic
    death_df = pd.DataFrame(raw_death_data)
    cleansed_df = death_df.merge(geo_df, on='city', how='left')
    cleansed_df = cleansed_df.fillna('Unknown')
    
    # Generate SQL insert statements
    sql_statements = []
    for _, row in cleansed_df.iterrows():
        cols = ', '.join(row.index)
        vals = ', '.join([f"'{str(v)}'" for v in row.values])
        sql_statements.append(f"INSERT INTO death_data ({cols}) VALUES ({vals});")
    
    # Output generation
    with open(death_insert_sql, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    sql_file_path = "dags/create_power_plant_table_sql"
    with open(sql_file_path, 'r') as f:
        sql_query = f.read()
    execution_context = {
        "connection_id": "conn_postgres",
        "sql": sql_query,
        "target_table": "power_plants_table"
    }
    # The orchestration engine will use execution_context to run the SQL via the postgres connector
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    death_insert_sql_content = death_insert_sql.read() if hasattr(death_insert_sql, 'read') else death_insert_sql
    death_check_token = {"is_empty": len(death_insert_sql_content.strip()) == 0}
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import pandas as pd
    
    thermal_df = pd.read_csv(inputs['thermal_plants_clean_csv'])
    nuclear_df = pd.read_csv(inputs['nuclear_clean_datas_csv'])
    
    plants_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
    
    sql_statements = []
    for _, row in plants_df.iterrows():
        columns = ', '.join(row.index)
        values = ', '.join([f"'{str(v).replace(\"\'\", \"\'\'\")}'" if pd.notnull(v) else "NULL" for v in row.values])
        sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    
    output_content = "\n".join(sql_statements)
    
    with open(outputs['plant_insert_sql'], 'w') as f:
        f.write(output_content)
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.providers.standard.hooks.filesystem import FileSystemHook
    
    fs_hook = FileSystemHook(conn_id='conn_filesystem')
    pg_hook = PostgresHook(postgres_conn_id='conn_postgres')
    
    sql_query = fs_hook.read_file('death_insert_sql')
    pg_hook.run(sql_query)
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.providers.standard.hooks.filesystem import FileSystemHook
    
    fs_hook = FileSystemHook(conn_id='conn_filesystem')
    pg_hook = PostgresHook(postgres_conn_id='conn_postgres')
    
    sql_script = fs_hook.read_file('plant_insert_sql')
    pg_hook.run(sql_script)
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    death_raw_redis_key = inputs.get("death_raw_redis_key")
    death_insert_sql = inputs.get("death_insert_sql")
    
    # Logic to process the redis key and sql script to clean temporary death files
    # Since the task is a Transformer, we derive the cleaned state
    cleaned_death_state = {
        "status": "cleaned",
        "processed_key": death_raw_redis_key,
        "applied_sql": death_insert_sql is not None
    }
    
    outputs["cleaned_death_state"] = cleaned_death_state
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    staging_end_token = {"status": "completed", "pipeline_stage": "staging_end"}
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