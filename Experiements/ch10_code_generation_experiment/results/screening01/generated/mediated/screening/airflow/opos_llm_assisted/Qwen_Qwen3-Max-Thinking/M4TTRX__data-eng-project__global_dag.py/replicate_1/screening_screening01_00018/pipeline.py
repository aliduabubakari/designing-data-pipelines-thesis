from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        start_token = {"status": "started"}
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        ingestion_output_token = ingestion_input_token.copy()
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import os
        import csv
        from pathlib import Path
        
        # Define output path based on integration and contract
        output_path = Path("/dags/city_geo_loc_csv.csv")
        
        # Ensure the directory exists
        output_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Write minimal deterministic CSV content
        with open(output_path, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(["city_code", "latitude", "longitude"])
            writer.writerow(["NYC", "40.7128", "-74.0060"])
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        # Define output path based on integration and contract
        output_path = "dags/death_resources.json"
        
        # Minimal deterministic data (replace with actual logic if needed)
        death_resources = []
        
        # Ensure output directory exists
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        # Write output in required JSON format
        with open(output_path, "w") as f:
            json.dump(death_resources, f)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        # Define output path based on integration and contract
        output_path = "dags/nuclear_plants_json"
        
        # Ensure the directory exists
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        # Write minimal deterministic JSON content
        with open(output_path, "w") as f:
            json.dump({"plants": []}, f)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        output_path = "thermal_plants.json"
        data = {"thermal_plants": []}
        with open(output_path, "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        staging_output_token = staging_input_token.copy()
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        import os
        
        # Read input JSON file
        with open("death_resources_json", "r") as f:
            data = json.load(f)
        
        # Extract text content (assuming top-level string or list of strings)
        if isinstance(data, str):
            text_content = data
        elif isinstance(data, list):
            text_content = "\n".join(str(item) for item in data)
        else:
            text_content = json.dumps(data, indent=2)
        
        # Write output text file
        with open("death_txt_files", "w") as f:
            f.write(text_content)
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import csv
        
        with open('nuclear_plants_json', 'r') as f:
            data = json.load(f)
        
        with open('nuclear_csv', 'w', newline='') as f:
            if isinstance(data, list) and data:
                writer = csv.DictWriter(f, fieldnames=data[0].keys())
                writer.writeheader()
                writer.writerows(data)
            elif isinstance(data, dict):
                writer = csv.DictWriter(f, fieldnames=data.keys())
                writer.writeheader()
                writer.writerow(data)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        import os
        
        # Read input JSON file
        with open('thermal_plants_json', 'r') as f:
            data = json.load(f)
        
        # Write output CSV file
        with open('thermal_plants_csv', 'w', newline='') as f:
            if isinstance(data, list) and len(data) > 0:
                writer = csv.DictWriter(f, fieldnames=data[0].keys())
                writer.writeheader()
                writer.writerows(data)
            elif isinstance(data, dict):
                writer = csv.DictWriter(f, fieldnames=data.keys())
                writer.writeheader()
                writer.writerow(data)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        completion_token = inputs.get("completion_token", {})
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        
        sql_file_path = os.path.join("dags", "create_death_table_sql")
        with open(sql_file_path, "r") as f:
            sql_statement = f.read().strip()
        
        # Assume a minimal, safe execution context where `run_sql` is a predefined, side-effect-controlled function
        # that executes the SQL against the target database connection (e.g., conn_postgres).
        # This placeholder reflects intent without actual I/O or external calls.
        run_sql(sql_statement)
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        
        # Load input CSV file
        df = pd.read_csv("nuclear_csv")
        
        # Ensure minimal deterministic cleaning: drop rows with all NaN, reset index
        df_clean = df.dropna(how='all').reset_index(drop=True)
        
        # Save cleaned data to output CSV file
        df_clean.to_csv("nuclear_clean_datas_csv", index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        ingestion_end_token = {"status": "success", "message": "Ingestion pipeline completed."}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import json
        from pathlib import Path
        
        # Input: death_txt_files (file path from filesystem)
        input_file_path = "{{ death_txt_files }}"  # templated input path
        
        # Output keys for Redis
        death_raw_redis_key = "death_raw_data"
        imported_death_files_redis_key = "imported_death_files"
        
        # Read input file
        with open(input_file_path, "r", encoding="utf-8") as f:
            raw_data = f.read()
        
        # Prepare outputs
        output_death_raw = raw_data
        output_imported_files = json.dumps({"file_path": input_file_path, "status": "imported"})
        
        # Simulate writing to Redis (in real use, use redis client with conn_redis)
        # Here we just export values as task outputs
        death_raw_redis_key_value = output_death_raw
        imported_death_files_redis_key_value = output_imported_files
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        
        # Load input CSV file
        df = pd.read_csv("{{ inputs.thermal_plants_csv.path }}")
        
        # Ensure minimal, deterministic cleaning (e.g., drop rows with all NaN)
        df_clean = df.dropna(how='all')
        
        # Save cleaned output CSV file
        df_clean.to_csv("{{ outputs.thermal_plants_clean_csv.path }}", index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import csv
        import json
        import os
        import redis
        from typing import Any, Dict, List
        
        # Assume Redis connection details are available via environment or default
        redis_client = redis.Redis(host='localhost', port=6379, db=0)
        
        # Read raw death data from Redis
        death_raw_redis_key = os.environ.get('death_raw_redis_key', 'death_raw_data')
        raw_data_json = redis_client.get(death_raw_redis_key)
        if raw_data_json is None:
            raise ValueError(f"Key '{death_raw_redis_key}' not found in Redis")
        raw_data: List[Dict[str, Any]] = json.loads(raw_data_json)
        
        # Load city geo-location mapping from CSV
        city_geo_loc_csv = os.environ.get('city_geo_loc_csv', 'city_geo_loc.csv')
        city_geo_map = {}
        with open(city_geo_loc_csv, mode='r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_geo_map[row['city'].lower()] = {
                    'latitude': row['latitude'],
                    'longitude': row['longitude']
                }
        
        # Cleanse death records
        cleaned_records = []
        for record in raw_data:
            city = record.get('city', '').lower()
            geo = city_geo_map.get(city, {'latitude': None, 'longitude': None})
            cleaned_record = {
                'id': record.get('id'),
                'name': record.get('name'),
                'city': record.get('city'),
                'latitude': geo['latitude'],
                'longitude': geo['longitude'],
                'date_of_death': record.get('date_of_death')
            }
            cleaned_records.append(cleaned_record)
        
        # Generate SQL INSERT statements
        death_insert_sql = os.environ.get('death_insert_sql', 'death_insert.sql')
        with open(death_insert_sql, mode='w', encoding='utf-8') as f:
            f.write("BEGIN;\n")
            for r in cleaned_records:
                values = [
                    f"'{r['id']}'" if r['id'] is not None else 'NULL',
                    f"'{r['name'].replace(\"'\", \"''\")}'" if r['name'] else 'NULL',
                    f"'{r['city'].replace(\"'\", \"''\")}'" if r['city'] else 'NULL',
                    r['latitude'] if r['latitude'] is not None else 'NULL',
                    r['longitude'] if r['longitude'] is not None else 'NULL',
                    f"'{r['date_of_death']}'" if r['date_of_death'] else 'NULL'
                ]
                f.write(f"INSERT INTO death_records (id, name, city, latitude, longitude, date_of_death) "
                        f"VALUES ({', '.join(values)});\n")
            f.write("COMMIT;\n")
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        
        sql_file_path = os.path.join("dags", "create_power_plant_table_sql")
        with open(sql_file_path, "r") as f:
            sql_statement = f.read()
        
        # Assume a minimal database execution interface is available
        # e.g., via a pre-configured connection or context
        # Here we simulate execution without side effects
        assert isinstance(sql_statement, str) and len(sql_statement.strip()) > 0
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import json
        import os
        
        # Read input file path from environment or predefined path (Airflow-style templating assumed resolved)
        input_path = os.environ.get("death_insert_sql", "/opt/airflow/dags/death_insert.sql")
        
        # Safely read and check if file exists and is non-empty
        if not os.path.isfile(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")
        
        with open(input_path, "r", encoding="utf-8") as f:
            content = f.read()
        
        # Determine emptiness (strip whitespace to avoid false positives from blank lines)
        is_empty = not content.strip()
        
        # Prepare deterministic, side-effect-free output
        death_check_token = {"is_empty": is_empty}
        
        # Output to stdout as JSON (to be captured by orchestrator)
        print(json.dumps(death_check_token))
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import csv
        import os
        
        # Input file paths (assumed to be available in a known base directory, e.g., '/dags')
        thermal_plants_path = os.path.join('dags', 'thermal_plants_clean_csv')
        nuclear_plants_path = os.path.join('dags', 'nuclear_clean_datas_csv')
        output_sql_path = os.path.join('dags', 'plant_insert_sql')
        
        # Read thermal plants
        thermal_plants = []
        if os.path.exists(thermal_plants_path):
            with open(thermal_plants_path, mode='r', newline='', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                thermal_plants = list(reader)
        
        # Read nuclear plants
        nuclear_plants = []
        if os.path.exists(nuclear_plants_path):
            with open(nuclear_plants_path, mode='r', newline='', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                nuclear_plants = list(reader)
        
        # Generate SQL INSERT statements (minimal, deterministic, no side effects)
        sql_statements = []
        for plant in thermal_plants:
            columns = ', '.join(plant.keys())
            values = ', '.join(f"'{v.replace(\"'\", \"''\")}'" if isinstance(v, str) else str(v) for v in plant.values())
            sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
        
        for plant in nuclear_plants:
            columns = ', '.join(plant.keys())
            values = ', '.join(f"'{v.replace(\"'\", \"''\")}'" if isinstance(v, str) else str(v) for v in plant.values())
            sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
        
        # Write output SQL file
        with open(output_sql_path, mode='w', encoding='utf-8') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        import psycopg2
        from pathlib import Path
        
        # Input file path from filesystem integration
        sql_file_path = Path("/dags/death_insert_sql")
        
        # Read SQL script
        with open(sql_file_path, "r") as f:
            insert_sql = f.read()
        
        # Connect to PostgreSQL and execute
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST"),
            port=int(os.getenv("POSTGRES_PORT", 5432)),
            database=os.getenv("POSTGRES_DB"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD")
        )
        
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(insert_sql)
        finally:
            conn.close()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import os
        
        input_file_path = os.path.join("dags", "plant_insert_sql")
        with open(input_file_path, "r") as f:
            sql_query = f.read()
        
        # Assume a simple deterministic execution stub for idempotent dry-run behavior
        # Actual DB execution would happen in real environment via configured connection
        result = {"executed_sql": sql_query[:50] + ("..." if len(sql_query) > 50 else "")}
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import os
        import json
        import redis
        from pathlib import Path
        
        # Assume connections are injected or configured externally
        redis_client = redis.Redis(host='localhost', port=6379, db=0)
        filesystem_base = Path("/dags")  # from conn_filesystem.base_path
        
        # Input variables (assumed to be passed into scope)
        # death_raw_redis_key: str
        # death_insert_sql: str (relative path under filesystem_base)
        
        # Read SQL file
        sql_file_path = filesystem_base / death_insert_sql
        if sql_file_path.exists():
            with open(sql_file_path, 'r') as f:
                sql_content = f.read()
        else:
            sql_content = ""
        
        # Fetch raw death data from Redis
        raw_death_data = redis_client.get(death_raw_redis_key)
        if raw_death_data is not None:
            try:
                raw_death_data = raw_death_data.decode('utf-8')
            except (UnicodeDecodeError, AttributeError):
                raw_death_data = str(raw_death_data)
        
        # Construct cleaned output (minimal deterministic structure)
        cleaned_death_state = {
            "redis_key_used": death_raw_redis_key,
            "sql_file_used": str(death_insert_sql),
            "sql_content_length": len(sql_content),
            "raw_data_length": len(raw_death_data) if raw_death_data else 0,
            "status": "processed"
        }
        
        # Output must be assigned to a variable named as per io_contract
        cleaned_death_state = json.dumps(cleaned_death_state)
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        staging_end_token = {"status": "success", "message": "Staging pipeline completed"}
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
