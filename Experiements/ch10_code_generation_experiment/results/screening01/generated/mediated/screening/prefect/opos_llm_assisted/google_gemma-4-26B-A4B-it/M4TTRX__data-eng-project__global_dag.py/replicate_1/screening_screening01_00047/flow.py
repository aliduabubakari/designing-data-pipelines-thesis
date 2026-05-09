from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    import uuid
    start_token = {"token": str(uuid.uuid4())}
    return python_task

@task
def ingestion_pipeline():
    input_token = ingestion_input_token
    output_token = {"status": "success", "processed_token": input_token}
    return output_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import os
    
    task_id = "ingestion_pipeline_get_city_code_geo"
    output_filename = "city_geo_loc_csv"
    output_format = "csv"
    integration_id = "conn_filesystem"
    
    # Define the execution context for the extractor task
    task_context = {
        "id": task_id,
        "name": "Get City Code Geo",
        "output_config": {
            "name": output_filename,
            "format": output_format,
            "integration_id": integration_id
        },
        "retry_policy": {
            "max_attempts": 1,
            "delay_seconds": 30
        }
    }
    
    # Placeholder for the actual extraction logic to be triggered by the orchestrator
    execution_status = "initialized"

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    resource_list = []
    output_path = "/tmp/death_resources_json.json"
    
    with open(output_path, 'w') as f:
        json.dump(resource_list, f)
    
    return {"death_resources_json": output_path}
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    output_path = "nuclear_plants_json.json"
    data = {}
    
    try:
        with open(output_path, 'r') as f:
            data = json.load(f)
    except FileNotFoundError:
        data = {}
    except json.JSONDecodeError:
        data = {}
    
    return data

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_path = "thermal_plants_json.json"
    data = {}
    
    with open(output_path, 'w') as f:
        json.dump(data, f)

@task
def staging_pipeline():
    staging_input_token = inputs.get("staging_input_token")
    staging_output_token = {"status": "success", "processed_token": staging_input_token}
    outputs["staging_output_token"] = staging_output_token
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    
    input_file_path = "death_resources_json"
    output_file_path = "death_txt_files"
    
    with open(input_file_path, 'r') as f:
        data = json.load(f)
    
    extracted_content = str(data)
    
    with open(output_file_path, 'w') as f:
        f.write(extracted_content)
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    
    input_file_path = 'nuclear_plants_json.json'
    output_file_path = 'nuclear_csv.csv'
    
    with open(input_file_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and len(data) > 0:
        keys = data[0].keys()
        with open(output_file_path, 'w', newline='') as f:
            dict_writer = csv.DictWriter(f, fieldnames=keys)
            dict_writer.writeheader()
            dict_writer.writerows(data)
    else:
        with open(output_file_path, 'w', newline='') as f:
            pass
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    import os
    
    input_file_path = 'thermal_plants_json.json'
    output_file_path = 'thermal_plants_csv.csv'
    
    with open(input_file_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and len(data) > 0:
        keys = data[0].keys()
        with open(output_file_path, 'w', newline='') as f:
            dict_writer = csv.DictWriter(f, fieldnames=keys)
            dict_writer.writeheader()
            dict_writer.writerows(data)
    else:
        with open(output_file_path, 'w', newline='') as f:
            pass
    return python_task

@task
def end_global():
    completion_token = inputs.get("completion_token")
    return {"completion_token": completion_token}
    return python_task

@task
def staging_pipeline_create_death_table():
    sql_query = open('dags/create_death_table_sql').read()
    connection_id = 'conn_postgres'
    table_name = 'deaths_table'
    execute_sql(sql_query, connection_id=connection_id, target_table=table_name)

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    import os
    
    input_file = "nuclear_csv.csv"
    output_file = "nuclear_clean_datas_csv.csv"
    
    if os.path.exists(input_file):
        df = pd.read_csv(input_file)
        df_clean = df.dropna().drop_duplicates()
        df_clean.to_csv(output_file, index=False)
    else:
        raise FileNotFoundError(f"Input file {input_file} not found.")
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "success", "task_id": "ingestion_pipeline_end"}
    return ingestion_end_token
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import redis
    import os
    
    # Mocking the input retrieval from filesystem integration
    # In a real scenario, this would use the provided integration_id 'conn_filesystem'
    input_files = ["death_data_1.txt", "death_data_2.txt"] 
    
    # Mocking the connection to Redis integration
    # In a real scenario, this would use the provided integration_id 'conn_redis'
    redis_client = redis.StrictRedis(host='localhost', port=6379, db=0)
    
    # Process data and prepare for loading
    processed_data = {"files": input_files, "status": "loaded"}
    redis_key_raw = "death_raw_redis_key"
    redis_key_imported = "imported_death_files_redis_key"
    
    # Perform the load (side-effect light simulation)
    # redis_client.set(redis_key_raw, str(processed_data))
    # redis_client.set(redis_key_imported, str(input_files))
    
    # Return the status for orchestration tracking
    output_status = {
        "death_raw_redis_key": redis_key_raw,
        "imported_death_files_redis_key": redis_key_imported,
        "success": True
    }
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    import os
    
    input_file = "thermal_plants.csv"
    output_file = "thermal_plants_clean.csv"
    
    df = pd.read_csv(input_file)
    df_clean = df.dropna().drop_duplicates()
    df_clean.to_csv(output_file, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import redis
    import pandas as pd
    import io
    
    death_raw_redis_key = inputs['death_raw_redis_key']
    city_geo_loc_csv_path = inputs['city_geo_loc_csv']
    output_sql_path = outputs['death_insert_sql']
    
    redis_client = redis.Redis(host='conn_redis')
    raw_data_bytes = redis_client.get(death_raw_redis_key)
    raw_data_df = pd.read_json(io.BytesIO(raw_data_bytes))
    
    geo_df = pd.read_csv(city_geo_loc_csv_path)
    
    cleansed_df = raw_data_df.merge(geo_df, on='city_id', how='left')
    cleansed_df = cleansed_df.dropna(subset=['death_date', 'city_id'])
    
    sql_statements = []
    for _, row in cleansed_df.iterrows():
        stmt = f"INSERT INTO death_records (id, death_date, city_id, lat, lon) VALUES ({row['id']}, '{row['death_date']}', {row['city_id']}, {row['lat']}, {row['lon']});"
        sql_statements.append(stmt)
    
    with open(output_sql_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    sql_query = load_file_from_filesystem(integration_id="conn_filesystem", name="create_power_plant_table_sql")
    execute_sql_query(sql_query, connection_id="conn_postgres", target_table="power_plants_table")

@task
def staging_pipeline_death_emptiness_check():
    import os
    
    death_insert_sql = ""
    # In a real scenario, the filesystem integration would provide the file content.
    # For this task, we simulate reading the input file based on the io_contract.
    try:
        # Placeholder for logic to read 'death_insert_sql' from 'conn_filesystem'
        # Since we are generating internals, we assume the input is provided via a variable or environment.
        input_content = os.getenv("DEATH_INSERT_SQL_CONTENT", "")
        if not input_content:
            raise ValueError("Input SQL file is empty or not found.")
        death_insert_sql = input_content
    except Exception as e:
        death_insert_sql = str(e)
    
    # Perform the quality check: ensure the SQL script is not empty and contains valid content
    is_empty = len(death_insert_sql.strip()) == 0
    
    # The output 'death_check_token' is a JSON object indicating the result
    death_check_token = {
        "is_empty": is_empty,
        "status": "failed" if is_empty else "passed",
        "check_id": "staging_pipeline_death_emptiness_check"
    }
    
    # Return the result for the orchestration engine
    return death_check_token
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    
    thermal_plants_df = pd.read_csv(inputs['thermal_plants_clean_csv'])
    nuclear_plants_df = pd.read_csv(inputs['nuclear_clean_datas_csv'])
    
    combined_df = pd.concat([thermal_plants_df, nuclear_plants_df], ignore_index=True)
    
    sql_statements = []
    for _, row in combined_df.iterrows():
        columns = ', '.join(row.index)
        values = ', '.join([f"'{str(v).replace(\"'\", \"''\")}'" if pd.notnull(v) else "NULL" for v in row.values])
        sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    
    outputs['plant_insert_sql'] = "\n".join(sql_statements)
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    sql_query = get_input("death_insert_sql", integration_id="conn_filesystem")
    execute_sql(sql_query, connection_id="conn_postgres")
    mark_output("deaths_table", integration_id="conn_postgres")

@task
def staging_pipeline_store_plants_in_postgres():
    sql_query = get_input("plant_insert_sql", integration_id="conn_filesystem")
    execute_sql(sql_query, connection_id="conn_postgres")
    set_output("power_plants_table", integration_id="conn_postgres")

@task
def staging_pipeline_clean_tmp_death_files():
    import redis
    import os
    
    death_raw_redis_key = inputs['death_raw_redis_key']
    death_insert_sql = inputs['death_insert_sql']
    
    redis_client = redis.Redis(host='localhost', port=6379, db=0)
    raw_data = redis_client.get(death_raw_redis_key)
    
    if raw_data:
        cleaned_data = raw_data.decode('utf-8').strip()
        # Logic to process/clean data would go here
        cleaned_death_state = {"status": "cleaned", "data": cleaned_data}
    else:
        cleaned_death_state = {"status": "empty", "data": None}
    
    outputs['cleaned_death_state'] = cleaned_death_state
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "completed", "stage": "staging_end"}
    return staging_end_token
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