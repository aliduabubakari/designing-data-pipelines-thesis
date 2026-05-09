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
    
    output_path = "dags/city_geo_loc_csv.csv"
    data = [["City", "Code", "Latitude", "Longitude"]]
    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(data)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    death_resources = [
        {"id": 1, "name": "Resource A", "type": "document"},
        {"id": 2, "name": "Resource B", "type": "link"},
        {"id": 3, "name": "Resource C", "type": "guide"}
    ]
    
    output_path = os.path.join("dags", "death_resources_json")
    with open(output_path, "w") as f:
        json.dump(death_resources, f)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants_json")
    data = {"plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "thermal_plants_json")
    data = {"plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    staging_output_token = staging_input_token
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    import os
    
    input_path = os.environ.get('death_resources_json')
    output_path = os.environ.get('death_txt_files')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    with open(output_path, 'w') as f:
        f.write(str(data))
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import json
    import csv
    import os
    
    input_path = os.environ.get('nuclear_plants_json')
    output_path = os.environ.get('nuclear_csv')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and data:
        fieldnames = data[0].keys()
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import csv
    import os
    
    input_path = os.environ.get('thermal_plants_json')
    output_path = os.environ.get('thermal_plants_csv')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and data:
        fieldnames = list(data[0].keys())
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def end_global(upstream_0):
    pass
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    import os
    import psycopg2
    
    sql_file_path = os.path.join('dags', 'create_death_table_sql')
    with open(sql_file_path, 'r') as f:
        sql_content = f.read().strip()
    
    conn = psycopg2.connect("")
    cursor = conn.cursor()
    cursor.execute(sql_content)
    conn.commit()
    cursor.close()
    conn.close()
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import pandas as pd
    df = pd.read_csv('nuclear_csv')
    df.to_csv('nuclear_clean_datas_csv', index=False)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "completed", "message": "Ingestion pipeline ended successfully"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    import os
    import redis
    
    def load_data_from_ingestion(death_txt_files):
        redis_client = redis.Redis()
        imported_files = []
        for file_path in death_txt_files:
            if os.path.exists(file_path):
                with open(file_path, 'r') as f:
                    content = f.read()
                key = f"death_raw:{os.path.basename(file_path)}"
                redis_client.set(key, content)
                imported_files.append(key)
        imported_key = "imported_death_files"
        redis_client.set(imported_key, str(imported_files))
        return imported_key, imported_files
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    df = pd.read_csv('thermal_plants_csv')
    df_clean = df.dropna()
    df_clean.to_csv('thermal_plants_clean_csv', index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import pandas as pd
    import redis
    
    # Read inputs
    redis_client = redis.Redis()
    death_data = redis_client.get('death_raw_redis_key')
    city_geo_data = pd.read_csv('city_geo_loc_csv.csv')
    
    # Cleanse death data (example transformation)
    death_df = pd.DataFrame(eval(death_data))
    death_df['city'] = death_df['city'].str.strip().str.title()
    death_df = death_df.merge(city_geo_data, on='city', how='left')
    
    # Generate SQL insert statements
    sql_statements = []
    for _, row in death_df.iterrows():
        sql = f"INSERT INTO deaths VALUES ({row['id']}, '{row['city']}', {row['lat']}, {row['lon']});"
        sql_statements.append(sql)
    
    # Write output
    with open('death_insert_sql.sql', 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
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
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    import json
    import os
    
    death_insert_sql_path = os.environ.get('death_insert_sql')
    if not death_insert_sql_path:
        raise ValueError("Input file path 'death_insert_sql' is not provided.")
    
    if not os.path.exists(death_insert_sql_path):
        raise FileNotFoundError(f"SQL file not found at {death_insert_sql_path}")
    
    with open(death_insert_sql_path, 'r') as f:
        sql_content = f.read().strip()
    
    is_empty = len(sql_content) == 0
    result = {"is_empty": is_empty}
    
    print(json.dumps(result))
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import pandas as pd
    import os
    
    thermal_plants_df = pd.read_csv('thermal_plants_clean_csv')
    nuclear_plants_df = pd.read_csv('nuclear_clean_datas_csv')
    combined_df = pd.concat([thermal_plants_df, nuclear_plants_df], ignore_index=True)
    sql_inserts = []
    for index, row in combined_df.iterrows():
        columns = ', '.join(row.index)
        values = ', '.join([f"'{str(val).replace("'", "''")}'" if isinstance(val, str) else str(val) for val in row])
        sql_inserts.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    with open('plant_insert_sql', 'w') as f:
        f.write('\n'.join(sql_inserts))
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    import os
    import psycopg2
    
    sql_file_path = os.environ.get('death_insert_sql')
    if not sql_file_path:
        raise ValueError("Input file path 'death_insert_sql' not provided")
    
    with open(sql_file_path, 'r') as f:
        sql_content = f.read().strip()
    
    conn = psycopg2.connect(
        host=os.environ.get('conn_postgres_host'),
        port=os.environ.get('conn_postgres_port'),
        dbname=os.environ.get('conn_postgres_dbname'),
        user=os.environ.get('conn_postgres_user'),
        password=os.environ.get('conn_postgres_password')
    )
    
    with conn.cursor() as cur:
        cur.execute(sql_content)
    conn.commit()
    conn.close()
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    import os
    import psycopg2
    
    sql_file_path = os.environ.get('plant_insert_sql')
    if not sql_file_path:
        raise ValueError("Input file path 'plant_insert_sql' not provided")
    
    with open(sql_file_path, 'r') as f:
        sql_content = f.read().strip()
    
    conn = psycopg2.connect(
        host=os.environ.get('PGHOST'),
        port=os.environ.get('PGPORT'),
        dbname=os.environ.get('PGDATABASE'),
        user=os.environ.get('PGUSER'),
        password=os.environ.get('PGPASSWORD')
    )
    
    cur = conn.cursor()
    cur.execute(sql_content)
    conn.commit()
    cur.close()
    conn.close()
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    import os
    import json
    import redis
    from pathlib import Path
    
    death_raw_redis_key = inputs['death_raw_redis_key']
    death_insert_sql_path = inputs['death_insert_sql']
    
    r = redis.Redis()
    raw_data = r.get(death_raw_redis_key)
    if raw_data:
        data = json.loads(raw_data)
    else:
        data = {}
    
    sql_content = Path(death_insert_sql_path).read_text()
    
    cleaned_data = {k: v for k, v in data.items() if v is not None}
    outputs['cleaned_death_state'] = cleaned_data
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    staging_end_token = {"status": "completed", "message": "Staging pipeline ended successfully"}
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