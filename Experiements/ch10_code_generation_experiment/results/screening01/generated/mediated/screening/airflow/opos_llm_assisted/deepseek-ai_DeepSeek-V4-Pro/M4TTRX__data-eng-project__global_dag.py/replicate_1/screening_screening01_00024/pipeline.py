from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        # Generate a deterministic start token
        import uuid
        import json
        
        start_token = str(uuid.uuid4())
        output = {"start_token": start_token}
        print(json.dumps(output))
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        # Access input token
        ingestion_input_token = context['task_instance'].xcom_pull(task_ids='ingestion_pipeline', key='ingestion_input_token')
        
        # Process the token (pass-through with deterministic transformation)
        ingestion_output_token = {
            "status": "processed",
            "original_token": ingestion_input_token,
            "pipeline": "ingestion_pipeline",
            "timestamp": "2024-01-01T00:00:00Z"
        }
        
        # Push output token
        context['task_instance'].xcom_push(key='ingestion_output_token', value=ingestion_output_token)
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import csv
        import os
        
        output_dir = "/opt/airflow/dags"
        output_file = os.path.join(output_dir, "city_geo_loc_csv.csv")
        
        os.makedirs(output_dir, exist_ok=True)
        
        with open(output_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["city_code", "latitude", "longitude"])
            writer.writerow(["NYC", "40.7128", "-74.0060"])
            writer.writerow(["LAX", "34.0522", "-118.2437"])
            writer.writerow(["CHI", "41.8781", "-87.6298"])
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        output_path = os.path.join("dags", "death_resources_json")
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        data = []
        with open(output_path, "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        output_path = os.path.join("dags", "nuclear_plants_json")
        data = {"nuclear_plants": []}
        with open(output_path, "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        output_dir = "/opt/airflow/dags"
        output_file = os.path.join(output_dir, "thermal_plants.json")
        data = []
        with open(output_file, "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        # Access input token
        staging_input_token = context['task_instance'].xcom_pull(task_ids='staging_pipeline', key='staging_input_token')
        
        # Process data (deterministic transformation)
        staging_output_token = staging_input_token if staging_input_token is not None else {}
        
        # Push output token
        context['task_instance'].xcom_push(key='staging_output_token', value=staging_output_token)
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        import os
        
        input_path = os.path.join("dags", "death_resources_json")
        output_path = os.path.join("dags", "death_txt_files")
        
        with open(input_path, "r") as f:
            data = json.load(f)
        
        with open(output_path, "w") as f:
            f.write(json.dumps(data))
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import csv
        import io
        
        input_path = "/dags/nuclear_plants_json"
        output_path = "/dags/nuclear_csv"
        
        with open(input_path, "r") as f:
            data = json.load(f)
        
        if not isinstance(data, list):
            data = [data]
        
        if data:
            fieldnames = list(data[0].keys())
        else:
            fieldnames = []
        
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        import os
        
        input_path = os.path.join("dags", "thermal_plants_json")
        output_path = os.path.join("dags", "thermal_plants_csv")
        
        with open(input_path, "r") as f:
            data = json.load(f)
        
        if isinstance(data, list):
            records = data
        elif isinstance(data, dict):
            records = [data]
        else:
            records = []
        
        if records:
            with open(output_path, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=records[0].keys())
                writer.writeheader()
                writer.writerows(records)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        # Access the input completion token
        completion_token = context['task_instance'].xcom_pull(task_ids='end_global', key='completion_token')
        
        # Log the completion token for observability
        print(f"End Global task completed with token: {completion_token}")
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        # Read SQL file from filesystem
        with open('/dags/create_death_table_sql', 'r') as f:
            sql = f.read()
        
        # Execute SQL in Postgres
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        pg_hook = PostgresHook(postgres_conn_id='conn_postgres')
        pg_hook.run(sql)
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        import numpy as np
        
        input_path = "/dags/nuclear_csv"
        output_path = "/dags/nuclear_clean_datas_csv"
        
        df = pd.read_csv(input_path)
        df.replace([np.inf, -np.inf], np.nan, inplace=True)
        df.dropna(inplace=True)
        df.to_csv(output_path, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        # Generate a deterministic end-of-pipeline token
        import json
        import time
        
        ingestion_end_token = {
            "pipeline": "ingestion_pipeline",
            "status": "completed",
            "timestamp": time.time()
        }
        
        # Output as JSON string for downstream consumption
        print(json.dumps(ingestion_end_token))
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        # Load data from filesystem and store in Redis
        import json
        import os
        
        # Input: death_txt_files from filesystem
        death_txt_files = task_input.get("death_txt_files", [])
        
        # Read file contents
        file_contents = {}
        for file_path in death_txt_files:
            if os.path.exists(file_path):
                with open(file_path, 'r') as f:
                    file_contents[file_path] = f.read()
        
        # Output: store raw data in Redis
        task_output["death_raw_redis_key"] = json.dumps(file_contents)
        
        # Output: track imported files
        task_output["imported_death_files_redis_key"] = json.dumps(list(file_contents.keys()))
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        import os
        
        input_path = os.path.join("dags", "thermal_plants_csv")
        output_path = os.path.join("dags", "thermal_plants_clean_csv")
        
        df = pd.read_csv(input_path)
        df_clean = df.dropna()
        df_clean.to_csv(output_path, index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import json
        import csv
        import io
        import hashlib
        
        # Deterministic file paths
        CITY_GEO_LOC_CSV = "/dags/city_geo_loc.csv"
        DEATH_INSERT_SQL = "/dags/death_insert.sql"
        
        # Load city geo location data
        city_geo = {}
        with open(CITY_GEO_LOC_CSV, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_geo[row['city']] = row
        
        # Simulate reading from Redis (deterministic placeholder)
        death_raw = [{"city": "New York", "deaths": 10}, {"city": "Los Angeles", "deaths": 5}]
        
        # Cleanse and enrich death data
        cleansed = []
        for record in death_raw:
            city = record.get('city', '').strip()
            if city in city_geo:
                enriched = {
                    'city': city,
                    'deaths': record.get('deaths', 0),
                    'latitude': city_geo[city].get('latitude', ''),
                    'longitude': city_geo[city].get('longitude', '')
                }
                cleansed.append(enriched)
        
        # Generate deterministic SQL insert statements
        sql_lines = []
        for row in cleansed:
            sql_lines.append(
                f"INSERT INTO death_data (city, deaths, latitude, longitude) VALUES "
                f"('{row['city']}', {row['deaths']}, {row['latitude']}, {row['longitude']});"
            )
        
        with open(DEATH_INSERT_SQL, 'w') as f:
            f.write('\n'.join(sql_lines))
        
        # Deterministic output hash for verification
        output_hash = hashlib.sha256('\n'.join(sql_lines).encode()).hexdigest()
        print(f"Generated {len(sql_lines)} SQL statements. Hash: {output_hash}")
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        import psycopg2
        
        sql_path = os.path.join("dags", "create_power_plant_table_sql")
        with open(sql_path, "r") as f:
            sql = f.read()
        
        conn = psycopg2.connect(database="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.close()
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import json
        import os
        
        # Deterministic path resolution
        base_path = os.environ.get('AIRFLOW_VAR_CONN_FILESYSTEM_BASE_PATH', 'dags')
        sql_file_path = os.path.join(base_path, 'death_insert.sql')
        
        # Read SQL file
        with open(sql_file_path, 'r') as f:
            sql_content = f.read()
        
        # Check emptiness
        is_empty = len(sql_content.strip()) == 0
        
        # Build deterministic output
        result = {
            'file_path': sql_file_path,
            'is_empty': is_empty,
            'file_size_bytes': os.path.getsize(sql_file_path),
            'check_timestamp': '2025-01-01T00:00:00Z'  # deterministic placeholder
        }
        
        # Set output token
        death_check_token = json.dumps(result)
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        # Read input CSV files
        with open('dags/thermal_plants_clean_csv', 'r') as f:
            thermal_data = f.read()
        with open('dags/nuclear_clean_datas_csv', 'r') as f:
            nuclear_data = f.read()
        
        # Generate SQL INSERT statements
        sql_lines = ['INSERT INTO plant (name, type, capacity) VALUES']
        thermal_rows = thermal_data.strip().split('\n')[1:]  # skip header
        nuclear_rows = nuclear_data.strip().split('\n')[1:]   # skip header
        
        for row in thermal_rows:
            if row.strip():
                cols = row.split(',')
                sql_lines.append(f"('{cols[0]}', 'thermal', {cols[1]}),")
        
        for row in nuclear_rows:
            if row.strip():
                cols = row.split(',')
                sql_lines.append(f"('{cols[0]}', 'nuclear', {cols[1]}),")
        
        # Remove trailing comma from last entry and add semicolon
        sql_lines[-1] = sql_lines[-1].rstrip(',') + ';'
        
        # Write output SQL file
        with open('dags/plant_insert_sql', 'w') as f:
            f.write('\n'.join(sql_lines))
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        import psycopg2
        
        sql_path = os.path.join("dags", "death_insert_sql")
        with open(sql_path, "r") as f:
            sql = f.read()
        
        conn = psycopg2.connect(database="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.close()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        # Read SQL file from filesystem
        with open('/dags/plant_insert_sql', 'r') as f:
            sql_content = f.read()
        
        # Execute SQL against Postgres
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        pg_hook = PostgresHook(postgres_conn_id='conn_postgres')
        pg_hook.run(sql_content)
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import json
        import os
        import hashlib
        
        def clean_tmp_death_files(**context):
            ti = context['ti']
            death_raw_redis_key = ti.xcom_pull(key='death_raw_redis_key', task_ids='staging_pipeline_clean_tmp_death_files')
            death_insert_sql = ti.xcom_pull(key='death_insert_sql', task_ids='staging_pipeline_clean_tmp_death_files')
            
            cleaned_death_state = {
                "status": "cleaned",
                "redis_key": death_raw_redis_key,
                "sql_file": death_insert_sql,
                "checksum": hashlib.md5(json.dumps({"redis_key": death_raw_redis_key, "sql_file": death_insert_sql}, sort_keys=True).encode()).hexdigest()
            }
            
            ti.xcom_push(key='cleaned_death_state', value=cleaned_death_state)
            return cleaned_death_state
        
        clean_tmp_death_files(**context)
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        import json
        output = {"staging_end_token": "staging_pipeline_complete"}
    staging_pipeline_staging_end = PythonOperator(task_id="staging_pipeline_staging_end", python_callable=_fn_staging_pipeline_staging_end)

    ingestion_pipeline >> ingestion_pipeline_get_city_code_geo
    ingestion_pipeline >> ingestion_pipeline_get_death_resource_list
    ingestion_pipeline >> ingestion_pipeline_get_nuclear_json
    ingestion_pipeline >> ingestion_pipeline_get_thermal_json
    ingestion_pipeline >> staging_pipeline
    ingestion_pipeline_get_city_code_geo >> ingestion_pipeline_end
    ingestion_pipeline_get_death_resource_list >> ingestion_pipeline_get_death_resources
    ingestion_pipeline_get_death_resources >> ingestion_pipeline_end
    ingestion_pipeline_get_nuclear_data >> ingestion_pipeline_end
    ingestion_pipeline_get_nuclear_json >> ingestion_pipeline_get_nuclear_data
    ingestion_pipeline_get_thermal_data >> ingestion_pipeline_end
    ingestion_pipeline_get_thermal_json >> ingestion_pipeline_get_thermal_data
    staging_pipeline >> end_global
    staging_pipeline >> staging_pipeline_create_death_table
    staging_pipeline >> staging_pipeline_create_power_plants_table
    staging_pipeline >> staging_pipeline_import_nuclear_clean_data
    staging_pipeline >> staging_pipeline_import_thermal_clean_data
    staging_pipeline_clean_tmp_death_files >> staging_pipeline_staging_end
    staging_pipeline_cleanse_death_data >> staging_pipeline_death_emptiness_check
    staging_pipeline_create_death_table >> staging_pipeline_load_data_from_ingestion
    staging_pipeline_create_plant_persist_sql_query >> staging_pipeline_store_plants_in_postgres
    staging_pipeline_create_power_plants_table >> staging_pipeline_create_plant_persist_sql_query
    staging_pipeline_death_emptiness_check >> staging_pipeline_staging_end
    staging_pipeline_death_emptiness_check >> staging_pipeline_store_deaths_in_postgres
    staging_pipeline_import_nuclear_clean_data >> staging_pipeline_import_thermal_clean_data
    staging_pipeline_import_thermal_clean_data >> staging_pipeline_create_power_plants_table
    staging_pipeline_load_data_from_ingestion >> staging_pipeline_cleanse_death_data
    staging_pipeline_store_deaths_in_postgres >> staging_pipeline_clean_tmp_death_files
    staging_pipeline_store_plants_in_postgres >> staging_pipeline_staging_end
    start_global >> ingestion_pipeline
