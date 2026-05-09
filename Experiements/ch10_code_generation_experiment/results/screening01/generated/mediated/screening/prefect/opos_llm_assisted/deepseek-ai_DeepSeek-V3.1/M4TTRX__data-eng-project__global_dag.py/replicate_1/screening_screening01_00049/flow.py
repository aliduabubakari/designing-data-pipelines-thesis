from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    start_token = {"status": "started"}
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = ingestion_input_token.copy()
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import os
    
    output_path = os.path.join("dags", "city_geo_loc_csv.csv")
    data = [["City", "Code", "Latitude", "Longitude"]]
    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(data)

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    death_resources = [
        {"id": 1, "name": "Resource A", "type": "document"},
        {"id": 2, "name": "Resource B", "type": "dataset"},
        {"id": 3, "name": "Resource C", "type": "guide"}
    ]
    
    output_path = os.path.join("dags", "death_resources_json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(death_resources, f, indent=2)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    output_path = "dags/nuclear_plants_json"
    data = {"plants": []}
    with open(output_path, 'w') as f:
        json.dump(data, f)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_path = os.path.join("dags", "thermal_plants_json")
    data = {"plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def staging_pipeline():
    staging_output_token = staging_input_token
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    import os
    
    input_path = os.environ.get('death_resources_json')
    output_path = os.environ.get('death_txt_files')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    with open(output_path, 'w') as f:
        f.write(str(data))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    
    with open('nuclear_plants_json', 'r') as f:
        data = json.load(f)
    
    with open('nuclear_csv', 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['id', 'name', 'capacity', 'location'])
        for plant in data:
            writer.writerow([plant.get('id'), plant.get('name'), plant.get('capacity'), plant.get('location')])
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    
    with open('thermal_plants_json', 'r') as json_file:
        data = json.load(json_file)
    
    with open('thermal_plants_csv', 'w', newline='') as csv_file:
        writer = csv.writer(csv_file)
        writer.writerow(['plant_id', 'name', 'capacity'])
        for plant in data:
            writer.writerow([plant['id'], plant['name'], plant['capacity']])
    return python_task

@task
def end_global():
    # End Global task: no-op completion
    pass
    return python_task

@task
def staging_pipeline_create_death_table():
    import os
    import sqlparse
    from prefect import task
    from prefect_sqlalchemy import SqlAlchemyConnector
    
    @task
    def staging_pipeline_create_death_table():
        with open("create_death_table_sql", "r") as sql_file:
            sql_content = sql_file.read()
        statements = sqlparse.split(sql_content)
        with SqlAlchemyConnector.load("conn_postgres") as database:
            for statement in statements:
                if statement.strip():
                    database.execute(statement)

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    input_path = "nuclear_csv"
    output_path = "nuclear_clean_datas_csv"
    df = pd.read_csv(input_path)
    df.to_csv(output_path, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "completed", "timestamp": "2023-10-05T12:00:00Z"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import redis
    
    input_path = os.environ.get('INPUT_death_txt_files')
    redis_client = redis.Redis.from_url(os.environ.get('CONN_REDIS_URL'))
    with open(input_path, 'r') as f:
        content = f.read()
    redis_client.set('death_raw_redis_key', content)
    redis_client.set('imported_death_files_redis_key', input_path)
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    
    input_path = "thermal_plants_csv"
    output_path = "thermal_plants_clean_csv"
    
    df = pd.read_csv(input_path)
    df_clean = df.dropna()
    df_clean.to_csv(output_path, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import redis
    import pandas as pd
    import os
    
    redis_client = redis.Redis()
    raw_data = redis_client.get('death_raw_redis_key')
    df_raw = pd.read_json(raw_data)
    
    csv_path = 'city_geo_loc_csv'
    df_geo = pd.read_csv(csv_path)
    
    df_merged = pd.merge(df_raw, df_geo, on='city_id', how='left')
    df_cleaned = df_merged.dropna(subset=['death_date', 'city_id'])
    
    sql_statements = []
    for _, row in df_cleaned.iterrows():
        sql = f"INSERT INTO deaths (death_date, city_id, geo_lat, geo_lon) VALUES ('{row['death_date']}', {row['city_id']}, {row['geo_lat']}, {row['geo_lon']});"
        sql_statements.append(sql)
    
    with open('death_insert_sql', 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    import os
    import psycopg2
    
    sql_file_path = os.path.join('dags', 'create_power_plant_table_sql')
    with open(sql_file_path, 'r') as f:
        sql_statement = f.read().strip()
    
    conn = psycopg2.connect("")
    cursor = conn.cursor()
    cursor.execute(sql_statement)
    conn.commit()
    cursor.close()
    conn.close()

@task
def staging_pipeline_death_emptiness_check():
    import os
    import json
    
    death_insert_sql_path = os.path.join('dags', 'death_insert_sql')
    if os.path.exists(death_insert_sql_path):
        with open(death_insert_sql_path, 'r') as f:
            sql_content = f.read()
        is_empty = len(sql_content.strip()) == 0
        death_check_token = {'is_empty': is_empty}
    else:
        death_check_token = {'is_empty': True, 'error': 'File not found'}
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    import os
    
    thermal_df = pd.read_csv('thermal_plants_clean_csv')
    nuclear_df = pd.read_csv('nuclear_clean_datas_csv')
    combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
    sql_statements = []
    for _, row in combined_df.iterrows():
        columns = ', '.join([f'"{col}"' for col in row.index])
        values = ', '.join([f"'{str(val).replace("'", "''")}'" if pd.notna(val) else 'NULL' for val in row])
        sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    with open('plant_insert_sql', 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    import os
    import psycopg2
    
    sql_file_path = os.environ.get('death_insert_sql')
    with open(sql_file_path, 'r') as f:
        sql_content = f.read().strip()
    
    conn = psycopg2.connect(os.environ.get('conn_postgres'))
    cursor = conn.cursor()
    cursor.execute(sql_content)
    conn.commit()
    cursor.close()
    conn.close()

@task
def staging_pipeline_store_plants_in_postgres():
    import os
    import psycopg2
    
    sql_file_path = os.path.join("dags", "plant_insert_sql")
    with open(sql_file_path, 'r') as f:
        sql_content = f.read().strip()
    
    conn = psycopg2.connect("")
    cursor = conn.cursor()
    cursor.execute(sql_content)
    conn.commit()
    cursor.close()
    conn.close()

@task
def staging_pipeline_clean_tmp_death_files():
    import os
    import json
    import redis
    
    # Initialize Redis connection
    r = redis.Redis()
    
    # Retrieve inputs
    death_raw_redis_key = r.get('death_raw_redis_key')
    with open('death_insert_sql', 'r') as f:
        death_insert_sql = f.read()
    
    # Clean temporary death files (simulate cleaning by removing any temp files in current directory)
    for file in os.listdir('.'):
        if file.startswith('temp_death_') and file.endswith('.tmp'):
            os.remove(file)
    
    # Prepare output
    cleaned_death_state = {'status': 'cleaned', 'files_removed': True}
    print(json.dumps(cleaned_death_state))
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "completed", "timestamp": "2023-10-01T12:00:00Z"}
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