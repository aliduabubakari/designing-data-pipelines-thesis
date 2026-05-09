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
        import csv
        import os
        
        output_path = os.path.join('dags', 'city_geo_loc_csv.csv')
        data = [['city_code', 'latitude', 'longitude']]
        with open(output_path, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerows(data)
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        death_resources = [
            {"id": 1, "name": "Resource A", "type": "document"},
            {"id": 2, "name": "Resource B", "type": "guide"},
            {"id": 3, "name": "Resource C", "type": "form"}
        ]
        
        output_path = os.path.join("dags", "death_resources_json")
        with open(output_path, "w") as f:
            json.dump(death_resources, f)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        data = [
            {"name": "Plant A", "capacity": 1000, "status": "operational"},
            {"name": "Plant B", "capacity": 2000, "status": "maintenance"}
        ]
        output_path = os.path.join("dags", "nuclear_plants_json")
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        output_path = os.path.join("dags", "thermal_plants_json")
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
        
        input_path = os.environ.get('death_resources_json')
        output_path = os.environ.get('death_txt_files')
        
        if not input_path or not output_path:
            raise ValueError("Missing required environment variables for input or output paths.")
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if not isinstance(data, list):
            raise ValueError("Input JSON must be a list of resources.")
        
        output_content = "\n".join([str(item) for item in data])
        
        with open(output_path, 'w') as f:
            f.write(output_content)
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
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
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        import os
        
        input_path = os.environ.get('thermal_plants_json')
        output_path = os.environ.get('thermal_plants_csv')
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list) and data:
            fieldnames = data[0].keys()
            with open(output_path, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        import json
        completion_token = json.loads('{{ ti.xcom_pull(task_ids="previous_task", key="completion_token") }}')
        print(f"End Global task received completion token: {completion_token}")
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        import psycopg2
        
        sql_file_path = os.path.join('dags', 'create_death_table_sql')
        with open(sql_file_path, 'r') as f:
            sql_statement = f.read().strip()
        
        conn = psycopg2.connect("")
        cursor = conn.cursor()
        cursor.execute(sql_statement)
        conn.commit()
        cursor.close()
        conn.close()
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        
        input_path = "nuclear_csv"
        output_path = "nuclear_clean_datas_csv"
        
        df = pd.read_csv(input_path)
        df.to_csv(output_path, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        ingestion_end_token = {"status": "completed", "timestamp": "2024-01-01T00:00:00Z"}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import redis
        
        def load_data_from_ingestion(**kwargs):
            ti = kwargs['ti']
            filesystem_path = os.getenv('FILESYSTEM_PATH', '/tmp')
            redis_host = os.getenv('REDIS_HOST', 'localhost')
            redis_port = int(os.getenv('REDIS_PORT', 6379))
            redis_db = int(os.getenv('REDIS_DB', 0))
            
            death_txt_files = ti.xcom_pull(task_ids='previous_task', key='death_txt_files')
            if not death_txt_files:
                return
            
            r = redis.Redis(host=redis_host, port=redis_port, db=redis_db)
            
            death_raw_key = 'death:raw'
            imported_files_key = 'imported:death:files'
            
            for file_path in death_txt_files:
                full_path = os.path.join(filesystem_path, file_path)
                if os.path.exists(full_path):
                    with open(full_path, 'r') as f:
                        content = f.read()
                    r.rpush(death_raw_key, content)
                    r.sadd(imported_files_key, file_path)
            
            ti.xcom_push(key='death_raw_redis_key', value=death_raw_key)
            ti.xcom_push(key='imported_death_files_redis_key', value=imported_files_key)
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        import os
        
        input_path = os.environ.get('thermal_plants_csv')
        output_path = os.environ.get('thermal_plants_clean_csv')
        
        df = pd.read_csv(input_path)
        df.to_csv(output_path, index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import pandas as pd
        import redis
        
        r = redis.Redis()
        death_data = r.get(death_raw_redis_key)
        df_death = pd.read_json(death_data)
        df_geo = pd.read_csv(city_geo_loc_csv)
        
        df_death['city'] = df_death['city'].str.strip().str.title()
        df_death['date'] = pd.to_datetime(df_death['date'], errors='coerce')
        df_death = df_death.dropna(subset=['date'])
        df_death = df_death.merge(df_geo, on='city', how='left')
        df_death = df_death.dropna(subset=['latitude', 'longitude'])
        
        sql_statements = []
        for _, row in df_death.iterrows():
            sql = f"INSERT INTO deaths VALUES ('{row['city']}', '{row['date'].date()}', {row['latitude']}, {row['longitude']});"
            sql_statements.append(sql)
        
        with open(death_insert_sql, 'w') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        import psycopg2
        
        sql_file_path = os.environ.get('create_power_plant_table_sql')
        if not sql_file_path:
            raise ValueError("SQL file path environment variable not set")
        
        with open(sql_file_path, 'r') as f:
            sql_content = f.read().strip()
        
        conn = psycopg2.connect(
            host=os.environ.get('PGHOST'),
            port=os.environ.get('PGPORT'),
            dbname=os.environ.get('PGDATABASE'),
            user=os.environ.get('PGUSER'),
            password=os.environ.get('PGPASSWORD')
        )
        
        with conn.cursor() as cur:
            cur.execute(sql_content)
        conn.commit()
        conn.close()
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import os
        import json
        
        death_insert_sql_path = os.path.join('dags', 'death_insert_sql')
        if not os.path.exists(death_insert_sql_path):
            raise FileNotFoundError(f"Input file not found: {death_insert_sql_path}")
        
        with open(death_insert_sql_path, 'r') as f:
            sql_content = f.read().strip()
        
        is_empty = len(sql_content) == 0
        result = {"is_empty": is_empty}
        
        death_check_token = json.dumps(result)
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import pandas as pd
        import os
        
        thermal_plants_df = pd.read_csv('thermal_plants_clean_csv')
        nuclear_plants_df = pd.read_csv('nuclear_clean_datas_csv')
        
        combined_plants_df = pd.concat([thermal_plants_df, nuclear_plants_df], ignore_index=True)
        
        sql_insert_statements = []
        for index, row in combined_plants_df.iterrows():
            columns = ', '.join(row.index)
            values = ', '.join([f"'{str(value).replace("'", "''")}'" if isinstance(value, str) else str(value) for value in row])
            sql_insert_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
        
        sql_content = '\n'.join(sql_insert_statements)
        
        with open('plant_insert_sql', 'w') as sql_file:
            sql_file.write(sql_content)
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        import psycopg2
        
        sql_file_path = os.path.join(os.environ.get('AIRFLOW_HOME', '/opt/airflow'), 'dags', 'death_insert_sql')
        with open(sql_file_path, 'r') as f:
            sql_content = f.read().strip()
        
        conn = psycopg2.connect(os.environ.get('DATABASE_URL', ''))
        cursor = conn.cursor()
        cursor.execute(sql_content)
        conn.commit()
        cursor.close()
        conn.close()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import os
        import psycopg2
        
        sql_file_path = os.environ.get('plant_insert_sql')
        if not sql_file_path:
            raise ValueError("Input file path 'plant_insert_sql' not provided")
        
        with open(sql_file_path, 'r') as f:
            sql_content = f.read().strip()
        
        conn = psycopg2.connect(os.environ.get('conn_postgres'))
        cursor = conn.cursor()
        cursor.execute(sql_content)
        conn.commit()
        cursor.close()
        conn.close()
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import os
        import json
        import redis
        from pathlib import Path
        
        death_raw_redis_key = inputs['death_raw_redis_key']
        death_insert_sql_path = inputs['death_insert_sql']
        
        r = redis.Redis()
        raw_data = r.get(death_raw_redis_key)
        if raw_data:
            raw_data = json.loads(raw_data)
        else:
            raw_data = {}
        
        sql_content = Path(death_insert_sql_path).read_text()
        
        cleaned_data = {
            'redis_key': death_raw_redis_key,
            'sql_content': sql_content,
            'raw_data_keys': list(raw_data.keys()) if isinstance(raw_data, dict) else []
        }
        
        outputs['cleaned_death_state'] = cleaned_data
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        staging_end_token = {"status": "completed", "message": "Staging pipeline ended successfully"}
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
