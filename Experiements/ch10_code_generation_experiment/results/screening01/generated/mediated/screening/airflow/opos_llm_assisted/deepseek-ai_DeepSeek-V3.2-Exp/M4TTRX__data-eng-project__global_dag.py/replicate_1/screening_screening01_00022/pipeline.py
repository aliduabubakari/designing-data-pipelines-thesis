from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        import json
        import uuid
        
        start_token = {"token": str(uuid.uuid4())}
        return json.dumps(start_token)
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        import json
        import os
        
        input_path = os.environ.get('INPUT_ingestion_input_token')
        output_path = os.environ.get('OUTPUT_ingestion_output_token')
        
        if input_path and os.path.exists(input_path):
            with open(input_path, 'r') as f:
                input_data = json.load(f)
            output_data = input_data
        else:
            output_data = {"status": "no_input"}
        
        if output_path:
            with open(output_path, 'w') as f:
                json.dump(output_data, f)
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import csv
        import os
        import json
        
        output_path = "dags/city_geo_loc_csv.csv"
        data = [
            ["city_code", "latitude", "longitude"],
            ["NYC", "40.7128", "-74.0060"],
            ["LON", "51.5074", "-0.1278"],
            ["TOK", "35.6762", "139.6503"]
        ]
        
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerows(data)
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        output_path = "dags/death_resources_json"
        data = {"resources": []}
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w') as f:
            json.dump(data, f)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        output_path = os.path.join("dags", "nuclear_plants_json")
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
        staging_output_token = staging_input_token
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        import os
        
        input_path = "death_resources_json"
        output_path = "death_txt_files"
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if not isinstance(data, list):
            raise ValueError("Input JSON must be a list of resources")
        
        text_content = ""
        for item in data:
            if isinstance(item, dict):
                text_content += json.dumps(item) + "\n"
            else:
                text_content += str(item) + "\n"
        
        with open(output_path, 'w') as f:
            f.write(text_content.strip())
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import csv
        import os
        
        input_path = "dags/nuclear_plants_json"
        output_path = "dags/nuclear_csv"
        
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
                writer = csv.writer(f)
                writer.writerow([])
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        import os
        
        input_path = os.path.join("dags", "thermal_plants_json")
        output_path = os.path.join("dags", "thermal_plants_csv")
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list) and data:
            fieldnames = data[0].keys()
            with open(output_path, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
        else:
            with open(output_path, 'w', newline='') as f:
                f.write('')
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        import json
        import sys
        
        def main():
            try:
                input_data = json.loads(sys.stdin.read())
                completion_token = input_data.get('completion_token', {})
                print(json.dumps({}))
            except Exception as e:
                print(json.dumps({"error": str(e)}), file=sys.stderr)
                sys.exit(1)
        
        if __name__ == "__main__":
            main()
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        import sys
        import logging
        from pathlib import Path
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
        
        def execute_sql_from_file(sql_file_path, conn_postgres):
            try:
                with open(sql_file_path, 'r') as f:
                    sql_content = f.read()
                if not sql_content.strip():
                    logger.warning("SQL file is empty")
                    return
                conn_postgres.execute(sql_content)
                logger.info(f"Executed SQL from {sql_file_path}")
            except Exception as e:
                logger.error(f"Failed to execute SQL: {e}")
                raise
        
        def main():
            sql_file_path = os.environ.get('create_death_table_sql')
            if not sql_file_path:
                raise ValueError("Environment variable 'create_death_table_sql' not set")
            if not Path(sql_file_path).exists():
                raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
            
            conn_postgres = None
            try:
                conn_postgres = create_postgres_connection()
                execute_sql_from_file(sql_file_path, conn_postgres)
                conn_postgres.commit()
            finally:
                if conn_postgres:
                    conn_postgres.close()
        
        if __name__ == "__main__":
            main()
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        import os
        
        input_path = os.path.join('dags', 'nuclear_csv')
        output_path = os.path.join('dags', 'nuclear_clean_datas_csv')
        
        df = pd.read_csv(input_path)
        df.to_csv(output_path, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        import json
        import datetime
        
        ingestion_end_token = {
            "status": "completed",
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "task_id": "ingestion_pipeline_end"
        }
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import json
        import redis
        
        def load_data_from_ingestion(death_txt_files):
            # Initialize Redis connection
            redis_client = redis.Redis()
            
            # Process each file path
            death_data = []
            imported_files = []
            
            for file_path in death_txt_files:
                if os.path.exists(file_path):
                    try:
                        with open(file_path, 'r') as f:
                            content = f.read()
                            death_data.append(content)
                            imported_files.append(file_path)
                    except Exception as e:
                        print(f"Error reading file {file_path}: {e}")
            
            # Store death data in Redis
            death_key = "death_raw_data"
            redis_client.set(death_key, json.dumps(death_data))
            
            # Store imported files list in Redis
            imported_key = "imported_death_files"
            redis_client.set(imported_key, json.dumps(imported_files))
            
            return death_key, imported_key
        
        # Execute the function with provided inputs
        death_txt_files = death_txt_files
        death_raw_redis_key, imported_death_files_redis_key = load_data_from_ingestion(death_txt_files)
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
        import os
        
        # Retrieve inputs from context
        death_raw_redis_key = context['ti'].xcom_pull(task_ids=None, key='death_raw_redis_key')
        city_geo_loc_csv_path = context['ti'].xcom_pull(task_ids=None, key='city_geo_loc_csv')
        
        # Load city geolocation data into a dictionary
        city_geo_data = {}
        with open(city_geo_loc_csv_path, mode='r') as csv_file:
            reader = csv.DictReader(csv_file)
            for row in reader:
                city_geo_data[row['city']] = {'lat': row['lat'], 'lon': row['lon']}
        
        # Simulate Redis data retrieval (since Redis connection details are not provided, mock data)
        # In a real scenario, use redis.Redis() to fetch data
        death_data_json = json.dumps([{"city": "New York", "deaths": 150}, {"city": "Los Angeles", "deaths": 200}])
        death_records = json.loads(death_data_json)
        
        # Cleanse and transform death data
        cleansed_records = []
        for record in death_records:
            city = record.get('city')
            deaths = record.get('deaths', 0)
            if city in city_geo_data:
                geo = city_geo_data[city]
                cleansed_records.append({
                    'city': city,
                    'deaths': deaths,
                    'latitude': geo['lat'],
                    'longitude': geo['lon']
                })
        
        # Generate SQL insert statements
        sql_statements = []
        for record in cleansed_records:
            sql = f"INSERT INTO death_data (city, deaths, latitude, longitude) VALUES ('{record['city']}', {record['deaths']}, {record['latitude']}, {record['longitude']});"
            sql_statements.append(sql)
        
        # Write SQL statements to a file
        output_path = '/tmp/death_insert.sql'
        with open(output_path, 'w') as sql_file:
            sql_file.write('\n'.join(sql_statements))
        
        # Push output path to XCom for downstream tasks
        context['ti'].xcom_push(key='death_insert_sql', value=output_path)
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        import sys
        sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))
        
        from airflow import DAG
        from airflow.operators.python import PythonOperator
        from datetime import datetime
        import logging
        
        def execute_sql_from_file(**context):
            import psycopg2
            from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
            
            task_instance = context['ti']
            dag_run = context['dag_run']
            
            input_file_path = task_instance.xcom_pull(
                dag_id=dag_run.dag_id,
                task_ids='previous_task',
                key='create_power_plant_table_sql'
            )
            
            if not input_file_path or not os.path.exists(input_file_path):
                raise FileNotFoundError(f"SQL file not found at path: {input_file_path}")
            
            with open(input_file_path, 'r') as sql_file:
                sql_content = sql_file.read()
            
            conn = psycopg2.connect(
                host=os.environ.get('POSTGRES_HOST'),
                database=os.environ.get('POSTGRES_DB'),
                user=os.environ.get('POSTGRES_USER'),
                password=os.environ.get('POSTGRES_PASSWORD'),
                port=os.environ.get('POSTGRES_PORT', 5432)
            )
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            
            try:
                with conn.cursor() as cursor:
                    cursor.execute(sql_content)
                    logging.info(f"Executed SQL from {input_file_path}")
            finally:
                conn.close()
        
        default_args = {
            'owner': 'airflow',
            'depends_on_past': False,
            'start_date': datetime(2023, 1, 1),
            'retries': 1,
            'retry_delay': timedelta(seconds=30)
        }
        
        dag = DAG(
            'staging_pipeline_create_power_plants_table',
            default_args=default_args,
            description='Create power plants table in PostgreSQL',
            schedule_interval=None,
            catchup=False
        )
        
        create_table_task = PythonOperator(
            task_id='create_power_plants_table',
            python_callable=execute_sql_from_file,
            dag=dag,
            provide_context=True
        )
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import os
        import json
        
        death_insert_sql_path = death_insert_sql['path']
        with open(death_insert_sql_path, 'r') as f:
            sql_content = f.read()
        sql_content_stripped = sql_content.strip()
        is_empty = not bool(sql_content_stripped)
        death_check_token = {'is_empty': is_empty, 'sql_length': len(sql_content_stripped)}
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import pandas as pd
        import os
        
        thermal_path = thermal_plants_clean_csv
        nuclear_path = nuclear_clean_datas_csv
        output_path = plant_insert_sql
        
        thermal_df = pd.read_csv(thermal_path)
        nuclear_df = pd.read_csv(nuclear_path)
        
        thermal_df['plant_type'] = 'thermal'
        nuclear_df['plant_type'] = 'nuclear'
        
        combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
        
        combined_df = combined_df.where(pd.notnull(combined_df), None)
        
        sql_statements = []
        for _, row in combined_df.iterrows():
            columns = []
            values = []
            for col, val in row.items():
                if val is not None:
                    columns.append(col)
                    if isinstance(val, str):
                        values.append(f"'{val}'")
                    else:
                        values.append(str(val))
            if columns:
                sql = f"INSERT INTO plants ({', '.join(columns)}) VALUES ({', '.join(values)});"
                sql_statements.append(sql)
        
        sql_content = '\n'.join(sql_statements)
        with open(output_path, 'w') as f:
            f.write(sql_content)
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        import sys
        import logging
        from pathlib import Path
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
        
        def execute_sql_from_file(sql_file_path, conn_postgres):
            try:
                with open(sql_file_path, 'r') as f:
                    sql_content = f.read()
                logger.info(f"Read SQL from {sql_file_path}")
                return sql_content
            except Exception as e:
                logger.error(f"Failed to read SQL file: {e}")
                raise
        
        def main():
            base_path = os.environ.get('CONN_FILESYSTEM_BASE_PATH', 'dags')
            death_insert_sql_path = os.path.join(base_path, 'death_insert_sql.sql')
            sql_content = execute_sql_from_file(death_insert_sql_path, 'conn_postgres')
            logger.info(f"SQL content length: {len(sql_content)}")
            print(sql_content)
        
        if __name__ == '__main__':
            main()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import os
        import sys
        import logging
        from pathlib import Path
        
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
        
        def load_sql_file(file_path):
            try:
                with open(file_path, 'r') as f:
                    return f.read()
            except FileNotFoundError:
                logger.error(f"SQL file not found: {file_path}")
                raise
            except Exception as e:
                logger.error(f"Error reading SQL file: {e}")
                raise
        
        def execute_sql(sql_content):
            try:
                import psycopg2
                conn = psycopg2.connect(
                    host=os.getenv('POSTGRES_HOST'),
                    database=os.getenv('POSTGRES_DB'),
                    user=os.getenv('POSTGRES_USER'),
                    password=os.getenv('POSTGRES_PASSWORD'),
                    port=os.getenv('POSTGRES_PORT', 5432)
                )
                cursor = conn.cursor()
                cursor.execute(sql_content)
                conn.commit()
                cursor.close()
                conn.close()
                logger.info("SQL executed successfully.")
            except psycopg2.Error as e:
                logger.error(f"Database error: {e}")
                raise
            except Exception as e:
                logger.error(f"Unexpected error during SQL execution: {e}")
                raise
        
        def main():
            sql_file_path = os.getenv('SQL_FILE_PATH', '/path/to/plant_insert_sql.sql')
            sql_content = load_sql_file(sql_file_path)
            execute_sql(sql_content)
        
        if __name__ == "__main__":
            main()
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import os
        import json
        import tempfile
        import shutil
        
        # Retrieve inputs from context
        death_raw_redis_key = context['ti'].xcom_pull(task_ids=None, key='death_raw_redis_key')
        death_insert_sql_path = context['ti'].xcom_pull(task_ids=None, key='death_insert_sql')
        
        # Simulate reading SQL file (filesystem integration)
        if os.path.exists(death_insert_sql_path):
            with open(death_insert_sql_path, 'r') as f:
                sql_content = f.read()
        else:
            sql_content = ""
        
        # Simulate Redis key processing (database integration)
        cleaned_data = {"redis_key": death_raw_redis_key, "sql_content_length": len(sql_content)}
        
        # Create temporary directory for processing
        temp_dir = tempfile.mkdtemp()
        try:
            temp_file_path = os.path.join(temp_dir, "processed.json")
            with open(temp_file_path, 'w') as f:
                json.dump(cleaned_data, f)
            
            # Simulate cleaning operation (remove temporary files)
            if os.path.exists(temp_file_path):
                os.remove(temp_file_path)
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)
        
        # Set output for next task
        context['ti'].xcom_push(key='cleaned_death_state', value=cleaned_data)
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        import json
        import os
        import sys
        
        output_path = os.environ.get('AIRFLOW_OUTPUT_PATH')
        if not output_path:
            sys.exit(1)
        
        result = {"staging_end_token": "staging_completed"}
        with open(output_path, 'w') as f:
            json.dump(result, f)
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
