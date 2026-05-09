from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        import uuid
        start_token = {"token": str(uuid.uuid4())}
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        input_token = ingestion_input_token
        output_token = {"status": "success", "processed_token": input_token}
        return output_token
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import pandas as pd
        import os
        
        output_filename = "city_geo_loc_csv.csv"
        output_path = os.path.join("/tmp", output_filename)
        
        # Mock data representing city code and geo-location
        data = {
            "city_code": ["NYC", "LON", "PAR", "TOK"],
            "latitude": [40.7128, 51.5074, 48.8566, 35.6895],
            "longitude": [-74.0060, -0.1278, 2.3522, 139.6917]
        }
        
        df = pd.DataFrame(data)
        df.to_csv(output_path, index=False)
        
        print(f"File saved to {output_path}")
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        resource_list = []
        output_path = "/tmp/death_resources_json.json"
        
        with open(output_path, 'w') as f:
            json.dump(resource_list, f)
        
        return {"death_resources_json": output_path}
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        output_path = "/tmp/nuclear_plants_json.json"
        data = {"nuclear_plants": []}
        
        with open(output_path, 'w') as f:
            json.dump(data, f)
        
        print(f"Created output file at {output_path}")
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        output_path = "/tmp/thermal_plants_json.json"
        data = {"status": "success", "data": []}
        
        with open(output_path, 'w') as f:
            json.dump(data, f)
        
        print(f"File written to {output_path}")
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        input_token = inputs['staging_input_token']
        output_token = {"status": "processed", "original_token": input_token}
        outputs['staging_output_token'] = output_token
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        
        input_file_path = 'path/to/death_resources_json.json'
        output_file_path = 'path/to/death_txt_files.txt'
        
        with open(input_file_path, 'r') as f:
            data = json.load(f)
        
        extracted_content = str(data)
        
        with open(output_file_path, 'w') as f:
            f.write(extracted_content)
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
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
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        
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
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        completion_token = inputs.get("completion_token")
        outputs = {"completion_token": completion_token}
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        sql_query = ""
        with open("/path/to/conn_filesystem/create_death_table_sql", "r") as f:
            sql_query = f.read()
        connection_id = "conn_postgres"
        target_table = "deaths_table"
        execution_status = {"query": sql_query, "connection": connection_id, "table": target_table}
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        import os
        
        input_file = 'nuclear_csv.csv'
        output_file = 'nuclear_clean_datas_csv.csv'
        
        df = pd.read_csv(input_file)
        df_clean = df.dropna().drop_duplicates()
        df_clean.to_csv(output_file, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        import datetime
        
        ingestion_end_token = {
            "status": "completed",
            "timestamp": datetime.datetime.utcnow().isoformat(),
            "task_id": "ingestion_pipeline_end"
        }
        
        return {"ingestion_end_token": ingestion_end_token}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import redis
        import json
        
        # Mocking the connection logic for the purpose of the task internal generation
        # In a real environment, these would use the provided integration IDs
        filesystem_path = "dags"
        redis_host = "localhost"
        redis_port = 6379
        
        # Input: death_txt_files (from conn_filesystem)
        # Output: death_raw_redis_key, imported_death_files_redis_key (to conn_redis)
        
        def load_data():
            # Simulate reading files from the filesystem integration
            # In practice, this would iterate through files matching a pattern in 'dags'
            input_files = ["death_data_1.txt", "death_data_2.txt"] 
            
            raw_data_content = []
            for file_name in input_files:
                # Simulating file read
                content = f"content_of_{file_name}"
                raw_data_content.append({"file": file_name, "data": content})
        
            # Prepare data for Redis
            death_raw_redis_key = "death_raw_data_key"
            imported_death_files_redis_key = "imported_death_files_list"
        
            # Simulate Redis connection and storage
            # r = redis.Redis(host=redis_host, port=redis_port)
            # r.set(death_raw_redis_key, json.dumps(raw_data_content))
            # r.set(imported_death_files_redis_key, json.dumps(input_files))
            
            return {
                "death_raw_redis_key": death_raw_redis_key,
                "imported_death_files_redis_key": imported_death_files_redis_key,
                "status": "success"
            }
        
        result = load_data()
        print(result)
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        import os
        
        input_file = 'thermal_plants.csv'
        output_file = 'thermal_plants_clean.csv'
        
        if os.path.exists(input_file):
            df = pd.read_csv(input_file)
            df_clean = df.dropna().drop_duplicates()
            df_clean.to_csv(output_file, index=False)
        else:
            raise FileNotFoundError(f"Input file {input_file} not found.")
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import redis
        import pandas as pd
        import io
        
        death_raw_redis_key = inputs['death_raw_redis_key']
        city_geo_loc_csv_path = inputs['city_geo_loc_csv']
        
        redis_client = redis.Redis(host='conn_redis_host', port=6379)
        raw_data_bytes = redis_client.get(death_raw_redis_key)
        raw_data_df = pd.read_json(io.BytesIO(raw_data_bytes))
        
        geo_df = pd.read_csv(city_geo_loc_csv_path)
        
        cleansed_df = raw_data_df.merge(geo_df, on='city_id', how='left')
        cleansed_df = cleansed_df.dropna(subset=['death_date', 'city_id'])
        
        sql_statements = []
        for _, row in cleansed_df.iterrows():
            stmt = f"INSERT INTO death_records (id, death_date, city_id, lat, lon) VALUES ({row['id']}, '{row['death_date']}', {row['city_id']}, {row['lat']}, {row['lon']});"
            sql_statements.append(stmt)
        
        outputs['death_insert_sql'] = "\n".join(sql_statements)
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        sql_query = get_input_file(integration_id="conn_filesystem", name="create_power_plant_table_sql")
        execute_sql(sql_query, connection_id="conn_postgres")
        output_table = "power_plants_table"
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import json
        
        death_insert_sql = ""
        # In a real scenario, this would be read from the filesystem via conn_filesystem
        # For this task, we simulate the input retrieval and the check logic.
        
        def perform_check(sql_content):
            # Simulate checking if the SQL content is empty or contains only whitespace
            is_empty = not sql_content or sql_content.strip() == ""
            return {"is_empty": is_empty, "status": "fail" if is_empty else "pass"}
        
        death_check_token = perform_check(death_insert_sql)
        print(json.dumps(death_check_token))
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import pandas as pd
        
        thermal_plants_df = pd.read_csv('thermal_plants_clean_csv')
        nuclear_plants_df = pd.read_csv('nuclear_clean_datas_csv')
        
        combined_df = pd.concat([thermal_plants_df, nuclear_plants_df], ignore_index=True)
        
        sql_statements = []
        for _, row in combined_df.iterrows():
            columns = ', '.join(row.index)
            values = ', '.join([f"'{str(v).replace(\"'\", \"''\")}'" if isinstance(v, str) else str(v) for v in row.values])
            sql = f"INSERT INTO plants ({columns}) VALUES ({values});"
            sql_statements.append(sql)
        
        with open('plant_insert_sql', 'w') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        sql_query = get_input("death_insert_sql", integration_id="conn_filesystem")
        execute_sql(sql_query, connection_id="conn_postgres")
        set_output("deaths_table", integration_id="conn_postgres")
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        sql_query = get_input("plant_insert_sql", integration_id="conn_filesystem")
        execute_sql(sql_query, connection_id="conn_postgres")
        mark_output_success("power_plants_table", integration_id="conn_postgres")
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import redis
        import os
        
        death_raw_redis_key = inputs['death_raw_redis_key']
        death_insert_sql = inputs['death_insert_sql']
        
        redis_client = redis.Redis(host='localhost', port=6379, db=0)
        raw_data = redis_client.get(death_raw_redis_key)
        
        if raw_data:
            cleaned_data = raw_data.decode('utf-8').strip()
            # Logic to process cleaned_data using death_insert_sql would go here
            outputs['cleaned_death_state'] = {"status": "success", "processed_key": death_raw_redis_key}
        else:
            outputs['cleaned_death_state'] = {"status": "no_data_found"}
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        staging_end_token = {"status": "success", "stage": "staging_end", "timestamp": 1715678400}
        return staging_end_token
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
