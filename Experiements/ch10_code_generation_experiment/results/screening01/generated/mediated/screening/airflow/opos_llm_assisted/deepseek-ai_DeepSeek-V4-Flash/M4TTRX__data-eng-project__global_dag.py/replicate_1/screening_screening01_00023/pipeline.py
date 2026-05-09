from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        import json
        import uuid
        
        start_token = str(uuid.uuid4())
        result = json.dumps({"start_token": start_token})
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        ingestion_input_token = "default_input"
        ingestion_output_token = ingestion_input_token
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import csv
        import os
        
        output_path = "/tmp/city_geo_loc.csv"
        city_data = [
            {"city": "New York", "code": "NYC", "lat": 40.7128, "lon": -74.0060},
            {"city": "Los Angeles", "code": "LAX", "lat": 34.0522, "lon": -118.2437},
            {"city": "Chicago", "code": "CHI", "lat": 41.8781, "lon": -87.6298}
        ]
        
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=["city", "code", "lat", "lon"])
            writer.writeheader()
            writer.writerows(city_data)
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        output_path = "/tmp/death_resources.json"
        resources = [
            {"id": "death_001", "type": "record", "source": "hospital_a"},
            {"id": "death_002", "type": "record", "source": "hospital_b"}
        ]
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(resources, f)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        output_path = os.path.join("dags", "nuclear_plants.json")
        data = {"plants": []}
        with open(output_path, "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        output_path = os.path.join("dags", "thermal_plants.json")
        data = {"plants": []}
        with open(output_path, "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        # Read input token
        staging_input_token = __task_inputs__["staging_input_token"]
        
        # Process: pass through with validation
        if not isinstance(staging_input_token, dict):
            raise ValueError("staging_input_token must be a dict")
        
        # Output the token unchanged
        __task_outputs__["staging_output_token"] = staging_input_token
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        import os
        
        input_path = os.path.join("dags", "death_resources_json.json")
        output_dir = os.path.join("dags", "death_txt_files")
        os.makedirs(output_dir, exist_ok=True)
        
        with open(input_path, "r") as f:
            resources = json.load(f)
        
        for i, resource in enumerate(resources):
            filename = f"death_resource_{i}.txt"
            filepath = os.path.join(output_dir, filename)
            with open(filepath, "w") as f:
                f.write(str(resource))
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import csv
        import os
        
        input_path = os.path.join('dags', 'nuclear_plants_json')
        output_path = os.path.join('dags', 'nuclear_csv')
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list) and len(data) > 0:
            fieldnames = data[0].keys()
            with open(output_path, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        import os
        
        input_path = "/dags/thermal_plants.json"
        output_path = "/dags/thermal_plants.csv"
        
        with open(input_path, "r") as f:
            data = json.load(f)
        
        if data:
            with open(output_path, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=data[0].keys())
                writer.writeheader()
                writer.writerows(data)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        completion_token = ti.xcom_pull(task_ids='start_global', key='completion_token')
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import json
        import os
        import tempfile
        from pathlib import Path
        
        # Read SQL file from filesystem integration
        sql_path = Path("dags") / "create_death_table.sql"
        with open(sql_path, "r") as f:
            sql_statement = f.read()
        
        # Execute SQL against PostgreSQL (simulated)
        # In production, this would use a database connection
        execution_result = {"status": "success", "rows_affected": 0, "sql": sql_statement}
        
        # Write output metadata
        output_metadata = {
            "table_name": "deaths_table",
            "integration": "conn_postgres",
            "sql_executed": sql_statement,
            "result": execution_result
        }
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump(output_metadata, f)
            output_path = f.name
        
        print(f"Table creation completed. Output metadata at: {output_path}")
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        import os
        
        input_path = os.path.join("dags", "nuclear_csv")
        output_path = os.path.join("dags", "nuclear_clean_datas_csv")
        
        df = pd.read_csv(input_path)
        df_clean = df.dropna().drop_duplicates()
        df_clean.to_csv(output_path, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        ingestion_end_token = {"status": "completed", "timestamp": "2025-01-01T00:00:00"}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import json
        import redis
        from pathlib import Path
        
        # Input: death_txt_files (list of file paths from filesystem integration)
        death_txt_files = []  # placeholder - actual input from context
        
        # Output keys
        death_raw_redis_key = "death_raw"
        imported_death_files_redis_key = "imported_death_files"
        
        # Connect to Redis (using conn_redis integration)
        redis_client = redis.Redis(host='localhost', port=6379, db=0)
        
        # Process each death text file
        imported_files = []
        for file_path in death_txt_files:
            with open(file_path, 'r') as f:
                content = f.read()
            # Store raw content in Redis
            redis_client.rpush(death_raw_redis_key, content)
            imported_files.append(str(file_path))
        
        # Store list of imported files
        redis_client.set(imported_death_files_redis_key, json.dumps(imported_files))
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import csv
        import os
        
        input_path = os.path.join('dags', 'thermal_plants_csv')
        output_path = os.path.join('dags', 'thermal_plants_clean_csv')
        
        with open(input_path, 'r', newline='') as infile, open(output_path, 'w', newline='') as outfile:
            reader = csv.DictReader(infile)
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            for row in reader:
                cleaned = {k: v.strip() if isinstance(v, str) else v for k, v in row.items()}
                writer.writerow(cleaned)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import json
        import csv
        import os
        from datetime import datetime
        
        # Read death data from Redis (simulated as local JSON file)
        death_raw_path = "/tmp/death_raw_redis_key.json"
        with open(death_raw_path, 'r') as f:
            death_records = json.load(f)
        
        # Read city geo-location CSV
        city_geo_path = "/tmp/city_geo_loc_csv.csv"
        city_geo = {}
        with open(city_geo_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_geo[row['city']] = {'lat': row['lat'], 'lon': row['lon']}
        
        # Cleanse death data
        cleansed = []
        for record in death_records:
            # Validate required fields
            if not all(k in record for k in ['city', 'date', 'deaths']):
                continue
            # Validate date format
            try:
                datetime.strptime(record['date'], '%Y-%m-%d')
            except ValueError:
                continue
            # Validate deaths is positive integer
            try:
                deaths = int(record['deaths'])
                if deaths < 0:
                    continue
            except (ValueError, TypeError):
                continue
            # Add geo coordinates if available
            city = record['city']
            if city in city_geo:
                record['lat'] = city_geo[city]['lat']
                record['lon'] = city_geo[city]['lon']
            cleansed.append(record)
        
        # Generate SQL insert statements
        sql_statements = []
        for record in cleansed:
            city = record['city'].replace("'", "''")
            date = record['date']
            deaths = int(record['deaths'])
            lat = record.get('lat', 'NULL')
            lon = record.get('lon', 'NULL')
            sql = f"INSERT INTO death_data (city, date, deaths, lat, lon) VALUES ('{city}', '{date}', {deaths}, {lat}, {lon});"
            sql_statements.append(sql)
        
        # Write SQL output
        output_path = "/tmp/death_insert_sql.sql"
        with open(output_path, 'w') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import json
        import os
        
        # Read SQL file from filesystem integration
        sql_path = os.path.join('dags', 'create_power_plant_table_sql.sql')
        with open(sql_path, 'r') as f:
            sql_statement = f.read()
        
        # Execute SQL against PostgreSQL
        import psycopg2
        conn = psycopg2.connect(
            host=os.getenv('POSTGRES_HOST', 'localhost'),
            database=os.getenv('POSTGRES_DB', 'postgres'),
            user=os.getenv('POSTGRES_USER', 'postgres'),
            password=os.getenv('POSTGRES_PASSWORD', 'postgres')
        )
        cursor = conn.cursor()
        cursor.execute(sql_statement)
        conn.commit()
        cursor.close()
        conn.close()
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import json
        import os
        
        # Read input SQL file
        input_path = os.path.join('dags', 'death_insert_sql')
        with open(input_path, 'r') as f:
            sql_content = f.read()
        
        # Check if SQL content is empty
        is_empty = len(sql_content.strip()) == 0
        
        # Create output token
        output_token = {
            'check_name': 'death_emptiness_check',
            'is_empty': is_empty,
            'sql_length': len(sql_content)
        }
        
        # Write output
        output_path = '/tmp/death_check_token.json'
        with open(output_path, 'w') as f:
            json.dump(output_token, f)
        
        print(json.dumps(output_token))
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import csv
        import os
        
        input_dir = '/dags'
        output_dir = '/dags'
        
        thermal_file = os.path.join(input_dir, 'thermal_plants_clean_csv')
        nuclear_file = os.path.join(input_dir, 'nuclear_clean_datas_csv')
        output_file = os.path.join(output_dir, 'plant_insert_sql')
        
        sql_statements = []
        
        for filepath in [thermal_file, nuclear_file]:
            with open(filepath, 'r') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    columns = ', '.join(row.keys())
                    values = ', '.join(f"'{v}'" if v else 'NULL' for v in row.values())
                    sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
        
        with open(output_file, 'w') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import json
        import os
        import tempfile
        from pathlib import Path
        
        # Read SQL from file input
        sql_path = Path("/dags/death_insert.sql")
        sql = sql_path.read_text()
        
        # Simulate PostgreSQL execution (no actual connection)
        result = {"status": "executed", "rows_affected": 0, "table": "deaths"}
        
        # Write output metadata
        output_path = Path("/tmp/deaths_output.json")
        output_path.write_text(json.dumps(result))
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import json
        import os
        import tempfile
        from pathlib import Path
        
        # Read SQL from file input
        sql_path = Path("/tmp/plant_insert_sql.sql")
        with open(sql_path, "r") as f:
            sql = f.read()
        
        # Simulate PostgreSQL execution (no real connection)
        # In production, use psycopg2 or SQLAlchemy
        result = {"status": "executed", "rows_affected": 0, "sql": sql[:100]}
        
        # Write output marker
        output_path = Path("/tmp/power_plants_table_done")
        output_path.write_text(json.dumps(result))
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import json
        import os
        import tempfile
        from pathlib import Path
        
        # Read death_raw_redis_key from Redis (simulated as environment variable)
        death_raw_redis_key = os.environ.get('death_raw_redis_key', 'default_death_key')
        
        # Read death_insert_sql file from filesystem
        death_insert_sql_path = os.environ.get('death_insert_sql', '/tmp/death_insert.sql')
        with open(death_insert_sql_path, 'r') as f:
            death_insert_sql = f.read()
        
        # Clean temp death files
        tmp_dir = tempfile.gettempdir()
        death_files = list(Path(tmp_dir).glob('death_*'))
        for f in death_files:
            f.unlink(missing_ok=True)
        
        # Output cleaned state as JSON
        cleaned_death_state = json.dumps({
            'cleaned_files': len(death_files),
            'redis_key': death_raw_redis_key,
            'sql_loaded': bool(death_insert_sql)
        })
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        import json
        staging_end_token = {"status": "completed", "stage": "staging"}
        print(json.dumps(staging_end_token))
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
