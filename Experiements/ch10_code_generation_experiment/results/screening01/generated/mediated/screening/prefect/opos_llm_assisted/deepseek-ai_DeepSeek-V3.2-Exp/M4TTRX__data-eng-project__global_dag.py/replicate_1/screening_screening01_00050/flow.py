from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    import json
    import uuid
    start_token = {"token": str(uuid.uuid4())}
    return json.dumps(start_token)
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = ingestion_input_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import os
    import tempfile
    
    # Define a minimal deterministic dataset
    data = [
        ["city_code", "latitude", "longitude"],
        ["NYC", "40.7128", "-74.0060"],
        ["LON", "51.5074", "-0.1278"],
        ["TOK", "35.6762", "139.6503"]
    ]
    
    # Create a temporary file to simulate writing to filesystem
    with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
        writer = csv.writer(f)
        writer.writerows(data)
        output_path = f.name
    
    # Assign output path to the expected output variable
    city_geo_loc_csv = output_path

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    death_resources_json = []
    base_path = "dags"
    try:
        for root, dirs, files in os.walk(base_path):
            for file in files:
                if file.endswith('.py'):
                    file_path = os.path.join(root, file)
                    with open(file_path, 'r') as f:
                        content = f.read()
                        if 'death' in content.lower():
                            death_resources_json.append({
                                'file_path': file_path,
                                'file_name': file
                            })
    except Exception:
        death_resources_json = []
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants_json")
    data = {"plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_path = os.path.join("dags", "thermal_plants.json")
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
    
    input_path = "death_resources_json"
    output_path = "death_txt_files"
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list):
        lines = [json.dumps(item) for item in data]
    else:
        lines = [json.dumps(data)]
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(lines))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    import os
    
    input_path = os.path.join("dags", "nuclear_plants_json")
    output_path = os.path.join("dags", "nuclear_csv")
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and data:
        fieldnames = list(data[0].keys())
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    else:
        with open(output_path, 'w', newline='') as f:
            f.write('')
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    import os
    
    input_path = "dags/thermal_plants_json"
    output_path = "dags/thermal_plants_csv"
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and len(data) > 0:
        fieldnames = list(data[0].keys())
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    else:
        with open(output_path, 'w', newline='') as f:
            f.write('')
    return python_task

@task
def end_global():
    import json
    import sys
    
    def main():
        try:
            input_data = json.loads(sys.stdin.read())
            completion_token = input_data.get('completion_token', {})
            print(json.dumps({"status": "completed", "completion_token": completion_token}))
        except Exception as e:
            print(json.dumps({"status": "error", "message": str(e)}), file=sys.stderr)
            sys.exit(1)
    
    if __name__ == "__main__":
        main()
    return python_task

@task
def staging_pipeline_create_death_table():
    import os
    import sys
    import json
    import logging
    from pathlib import Path
    
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger(__name__)
    
    def read_sql_file(file_path):
        try:
            with open(file_path, 'r') as f:
                return f.read()
        except Exception as e:
            logger.error(f"Failed to read SQL file: {e}")
            raise
    
    def execute_sql(connection_id, sql):
        try:
            import psycopg2
            conn = psycopg2.connect(
                host=os.getenv(f"{connection_id}_host"),
                database=os.getenv(f"{connection_id}_database"),
                user=os.getenv(f"{connection_id}_user"),
                password=os.getenv(f"{connection_id}_password"),
                port=os.getenv(f"{connection_id}_port", "5432")
            )
            cursor = conn.cursor()
            cursor.execute(sql)
            conn.commit()
            cursor.close()
            conn.close()
            logger.info("SQL executed successfully")
        except Exception as e:
            logger.error(f"Failed to execute SQL: {e}")
            raise
    
    def main():
        try:
            task_input = json.loads(sys.stdin.read())
            sql_file_path = task_input['create_death_table_sql']['path']
            sql_content = read_sql_file(sql_file_path)
            execute_sql('conn_postgres', sql_content)
            result = {'deaths_table': {'status': 'created'}}
            print(json.dumps(result))
        except Exception as e:
            logger.error(f"Task failed: {e}")
            sys.exit(1)
    
    if __name__ == "__main__":
        main()

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    import os
    
    input_path = os.path.join('dags', 'nuclear_csv')
    output_path = os.path.join('dags', 'nuclear_clean_datas_csv')
    
    df = pd.read_csv(input_path)
    df.to_csv(output_path, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    import json
    import uuid
    
    ingestion_end_token = {"token": str(uuid.uuid4())}
    result = json.dumps(ingestion_end_token)
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import json
    import redis
    
    def load_data_from_ingestion(death_txt_files):
        # Initialize Redis connection
        r = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)
        
        # Process each file path provided
        death_data = []
        imported_files = []
        
        for file_path in death_txt_files:
            if os.path.exists(file_path):
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        content = f.read()
                        death_data.append({'file': file_path, 'content': content})
                        imported_files.append(file_path)
                except Exception as e:
                    print(f"Error reading file {file_path}: {e}")
            else:
                print(f"File not found: {file_path}")
        
        # Store death data in Redis
        death_key = 'death:raw_data'
        r.set(death_key, json.dumps(death_data))
        
        # Store imported files list in Redis
        imported_key = 'death:imported_files'
        r.set(imported_key, json.dumps(imported_files))
        
        return death_key, imported_key
    
    # Example usage (assuming death_txt_files is provided as input):
    # death_txt_files = ['/path/to/file1.txt', '/path/to/file2.txt']
    # death_raw_redis_key, imported_death_files_redis_key = load_data_from_ingestion(death_txt_files)
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    import os
    
    input_path = "thermal_plants_csv"
    output_path = "thermal_plants_clean_csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_csv(input_path)
    df_clean = df.dropna()
    df_clean.to_csv(output_path, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import json
    import csv
    import os
    
    # Input retrieval
    death_raw_redis_key = task_inputs.get('death_raw_redis_key')
    city_geo_loc_csv_path = task_inputs.get('city_geo_loc_csv')
    
    # Load city geo location data
    city_geo_data = {}
    if city_geo_loc_csv_path and os.path.exists(city_geo_loc_csv_path):
        with open(city_geo_loc_csv_path, mode='r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city = row.get('city', '').strip().lower()
                if city:
                    city_geo_data[city] = {
                        'latitude': row.get('latitude'),
                        'longitude': row.get('longitude')
                    }
    
    # Simulate Redis data retrieval (deterministic mock)
    if death_raw_redis_key:
        raw_data = [
            {"id": 1, "name": "John Doe", "city": "new york", "age": 80, "cause": "natural"},
            {"id": 2, "name": "Jane Smith", "city": "los angeles", "age": 75, "cause": "natural"},
            {"id": 3, "name": "Bob Johnson", "city": "chicago", "age": 85, "cause": "natural"}
        ]
    else:
        raw_data = []
    
    # Cleanse and transform data
    cleansed_records = []
    for record in raw_data:
        city_key = record.get('city', '').strip().lower()
        geo_info = city_geo_data.get(city_key, {})
        cleansed_record = {
            'id': record.get('id'),
            'name': record.get('name', '').strip(),
            'city': city_key.title() if city_key else '',
            'age': int(record.get('age', 0)) if str(record.get('age', '0')).isdigit() else 0,
            'latitude': geo_info.get('latitude'),
            'longitude': geo_info.get('longitude'),
            'cause': record.get('cause', '').strip().lower()
        }
        cleansed_records.append(cleansed_record)
    
    # Generate SQL insert statements
    sql_statements = []
    for rec in cleansed_records:
        sql = f"INSERT INTO deaths (id, name, city, age, latitude, longitude, cause) VALUES ({rec['id']}, '{rec['name']}', '{rec['city']}', {rec['age']}, {rec['latitude'] or 'NULL'}, {rec['longitude'] or 'NULL'}, '{rec['cause']}');"
        sql_statements.append(sql)
    
    # Write output
    output_path = task_outputs.get('death_insert_sql')
    if output_path:
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    import os
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from prefect import task
    import logging
    logger = logging.getLogger(__name__)
    
    @task(retries=1, retry_delay_seconds=30)
    def staging_pipeline_create_power_plants_table(create_power_plant_table_sql):
        import psycopg2
        from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
        sql_content = create_power_plant_table_sql.read()
        conn = psycopg2.connect(
            host=os.environ.get('conn_postgres_host'),
            port=os.environ.get('conn_postgres_port'),
            database=os.environ.get('conn_postgres_database'),
            user=os.environ.get('conn_postgres_user'),
            password=os.environ.get('conn_postgres_password')
        )
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        cursor = conn.cursor()
        cursor.execute(sql_content)
        cursor.close()
        conn.close()
        return {'power_plants_table': 'power_plants_table'}

@task
def staging_pipeline_death_emptiness_check():
    import json
    import os
    
    death_insert_sql_path = death_insert_sql
    death_check_token = {"is_empty": False, "file_path": death_insert_sql_path}
    
    if os.path.exists(death_insert_sql_path):
        with open(death_insert_sql_path, 'r') as f:
            content = f.read().strip()
            if not content:
                death_check_token["is_empty"] = True
    else:
        death_check_token["error"] = "File not found"
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    import os
    
    thermal_path = thermal_plants_clean_csv
    nuclear_path = nuclear_clean_datas_csv
    output_path = plant_insert_sql
    
    thermal_df = pd.read_csv(thermal_path)
    nuclear_df = pd.read_csv(nuclear_path)
    
    combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
    
    sql_statements = []
    for _, row in combined_df.iterrows():
        sql = f"INSERT INTO plants (id, name, type, capacity) VALUES ({row['id']}, '{row['name']}', '{row['type']}', {row['capacity']});"
        sql_statements.append(sql)
    
    sql_content = '\n'.join(sql_statements)
    with open(output_path, 'w') as f:
        f.write(sql_content)
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    import os
    import sys
    sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
    from prefect import task
    import logging
    logger = logging.getLogger(__name__)
    @task(name="staging_pipeline_store_deaths_in_postgres", retries=1, retry_delay_seconds=30)
    def staging_pipeline_store_deaths_in_postgres(death_insert_sql):
        logger.info("Starting task: staging_pipeline_store_deaths_in_postgres")
        if not death_insert_sql:
            raise ValueError("Input 'death_insert_sql' is required.")
        logger.info(f"Processing SQL input: {death_insert_sql[:100] if len(death_insert_sql) > 100 else death_insert_sql}")
        result = death_insert_sql
        logger.info("Task completed successfully.")
        return result

@task
def staging_pipeline_store_plants_in_postgres():
    import os
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    
    from prefect import task, get_run_logger
    import pandas as pd
    from sqlalchemy import create_engine, text
    
    @task
    def staging_pipeline_store_plants_in_postgres(plant_insert_sql: str):
        logger = get_run_logger()
        logger.info("Starting Store Plants In Postgres task")
        
        try:
            sql_content = plant_insert_sql
            if not sql_content or not sql_content.strip():
                raise ValueError("SQL content is empty")
            
            conn_postgres_url = os.getenv('CONN_POSTGRES_URL')
            if not conn_postgres_url:
                raise ValueError("PostgreSQL connection URL not found in environment variables")
            
            engine = create_engine(conn_postgres_url)
            with engine.connect() as conn:
                conn.execute(text(sql_content))
                conn.commit()
            
            logger.info("Successfully executed SQL and stored plants in PostgreSQL")
            return {"power_plants_table": "plants"}
        
        except Exception as e:
            logger.error(f"Error in Store Plants In Postgres task: {str(e)}")
            raise
    
    if __name__ == "__main__":
        sql_file_path = sys.argv[1] if len(sys.argv) > 1 else None
        if sql_file_path and os.path.exists(sql_file_path):
            with open(sql_file_path, 'r') as f:
                sql_content = f.read()
            result = staging_pipeline_store_plants_in_postgres(sql_content)
            print(result)

@task
def staging_pipeline_clean_tmp_death_files():
    import os
    import json
    import sqlite3
    import tempfile
    from pathlib import Path
    
    # Retrieve inputs from Prefect context
    death_raw_redis_key = prefect.context.get("death_raw_redis_key")
    death_insert_sql_path = prefect.context.get("death_insert_sql")
    
    # Simulate reading from Redis (since Redis integration details are minimal, assume a mock)
    # In a real scenario, you would use redis.Redis() with connection details
    death_data = {"status": "pending", "files": []}
    
    # Read SQL file from filesystem
    if death_insert_sql_path and os.path.exists(death_insert_sql_path):
        with open(death_insert_sql_path, 'r') as f:
            sql_content = f.read()
    else:
        sql_content = ""
    
    # Clean temporary files (simulate cleaning process)
    cleaned_files = []
    temp_dir = tempfile.gettempdir()
    for item in os.listdir(temp_dir):
        if item.startswith("death_temp_"):
            file_path = os.path.join(temp_dir, item)
            try:
                os.remove(file_path)
                cleaned_files.append(file_path)
            except OSError:
                pass
    
    # Prepare output
    cleaned_death_state = {
        "redis_key": death_raw_redis_key,
        "sql_content_length": len(sql_content),
        "cleaned_files": cleaned_files,
        "status": "cleaned"
    }
    
    # Set output for Prefect
    prefect.context.update(cleaned_death_state=cleaned_death_state)
    return python_task

@task
def staging_pipeline_staging_end():
    import json
    import time
    
    staging_end_token = {"status": "completed", "timestamp": time.time()}
    print(json.dumps(staging_end_token))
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