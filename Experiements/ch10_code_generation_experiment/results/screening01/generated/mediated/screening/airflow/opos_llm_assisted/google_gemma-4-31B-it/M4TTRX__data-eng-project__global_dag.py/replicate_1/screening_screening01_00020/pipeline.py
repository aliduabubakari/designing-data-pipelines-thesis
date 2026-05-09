from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        start_token = {"status": "initiated", "timestamp": "2023-01-01T00:00:00Z"}
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        ingestion_input_token = inputs.get('ingestion_input_token')
        ingestion_output_token = {"status": "success", "processed_input": ingestion_input_token}
        outputs['ingestion_output_token'] = ingestion_output_token
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import pandas as pd
        
        # Mocking the extraction logic for city geo location data
        # In a real scenario, this would involve reading from a source or API
        data = {
            "city_code": ["NYC", "LON", "TOK"],
            "latitude": [40.7128, 51.5074, 35.6895],
            "longitude": [-74.0060, -0.1278, 139.6917]
        }
        df = pd.DataFrame(data)
        
        # Define output path based on integration_details (conn_filesystem)
        output_path = "dags/city_geo_loc.csv"
        df.to_csv(output_path, index=False)
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        # Mocking the extraction of death resource list
        # In a real scenario, this would involve scanning a directory or querying a source
        death_resources = [
            {"id": "res_001", "type": "record", "status": "pending"},
            {"id": "res_002", "type": "certificate", "status": "processed"}
        ]
        
        output_filename = "death_resources.json"
        with open(output_filename, "w") as f:
            json.dump(death_resources, f)
        
        death_resources_json = output_filename
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        # Define the output path based on the integration details
        output_path = "dags/nuclear_plants_json"
        
        # Minimal deterministic operation to ensure the output file exists as a JSON
        # In a real scenario, this would be the extraction logic.
        data = {"status": "success", "data": []}
        with open(output_path, 'w') as f:
            json.dump(data, f)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        # Configuration from io_contract and integration_details
        output_file_name = "thermal_plants_json"
        integration_id = "conn_filesystem"
        
        # Mocking the extraction logic for a thermal plants JSON file
        # In a real scenario, this would involve reading from a source or API
        thermal_data = {
            "plants": [
                {"id": 1, "name": "Thermal Plant A", "capacity_mw": 500, "status": "active"},
                {"id": 2, "name": "Thermal Plant B", "capacity_mw": 800, "status": "maintenance"}
            ],
            "metadata": {"source": "thermal_inventory", "version": "1.0"}
        }
        
        # Deterministic write to the filesystem as specified in the io_contract
        with open(f"{output_file_name}.json", "w") as f:
            json.dump(thermal_data, f, indent=4)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        staging_output_token = staging_input_token
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        
        # Input: death_resources_json (file content)
        # Output: death_txt_files (text content)
        
        input_data = json.loads(death_resources_json)
        output_content = "\n".join(map(str, input_data))
        death_txt_files = output_content
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import pandas as pd
        
        with open(nuclear_plants_json, 'r') as f:
            data = json.load(f)
        
        df = pd.DataFrame(data)
        df.to_csv(nuclear_csv, index=False)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import pandas as pd
        
        with open(thermal_plants_json, 'r') as f:
            data = json.load(f)
        
        df = pd.DataFrame(data)
        df.to_csv(thermal_plants_csv, index=False)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        completion_token = inputs.get('completion_token')
        print(f"Task end_global completed with token: {completion_token}")
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        # Load SQL script from filesystem
        sql_path = os.path.join('dags', 'create_death_table_sql')
        with open(sql_path, 'r') as f:
            sql_query = f.read()
        
        # Execute SQL on Postgres connection
        pg_hook = PostgresHook(postgres_conn_id='conn_postgres')
        pg_hook.run(sql_query)
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        
        df = pd.read_csv(nuclear_csv)
        df_clean = df.dropna().drop_duplicates()
        df_clean.to_csv(nuclear_clean_datas_csv, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        ingestion_end_token = {"status": "completed", "timestamp": "2023-10-27T00:00:00Z"}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import redis
        
        # Integration configurations
        filesystem_base_path = "dags"
        redis_conn_params = {"host": "localhost", "port": 6379, "db": 0}
        
        # Input: death_txt_files from conn_filesystem
        input_files = [f for f in os.listdir(filesystem_base_path) if f.endswith('.txt')]
        
        # Processing and Loading to conn_redis
        r = redis.Redis(**redis_conn_params)
        all_data = []
        
        for file_name in input_files:
            with open(os.path.join(filesystem_base_path, file_name), 'r') as f:
                all_data.append(f.read())
        
        # Output: death_raw_redis_key
        r.set("death_raw_redis_key", str(all_data))
        
        # Output: imported_death_files_redis_key
        r.set("imported_death_files_redis_key", str(input_files))
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        
        input_file = "thermal_plants_csv"
        output_file = "thermal_plants_clean_csv"
        
        df = pd.read_csv(input_file)
        df_clean = df.dropna().drop_duplicates()
        df_clean.to_csv(output_file, index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import pandas as pd
        import redis
        import csv
        
        # Input retrieval
        redis_client = redis.Redis(host='localhost', port=6379, db=0)
        raw_death_data = redis_client.get(death_raw_redis_key)
        city_geo_df = pd.read_csv(city_geo_loc_csv)
        
        # Transformation logic
        death_df = pd.read_json(raw_death_data) if raw_death_data else pd.DataFrame()
        cleansed_df = death_df.merge(city_geo_df, on='city', how='left') if not death_df.empty else pd.DataFrame()
        
        # Generate SQL insert statements
        sql_statements = []
        if not cleansed_df.empty:
            for _, row in cleansed_df.iterrows():
                cols = ', '.join(row.index)
                vals = ', '.join([f"'{str(v)}'" for v in row.values])
                sql_statements.append(f"INSERT INTO death_data ({cols}) VALUES ({vals});")
        
        # Output writing
        with open(death_insert_sql, 'w') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        sql_script = open('dags/create_power_plant_table_sql', 'r').read()
        connection = postgres_hook.get_conn()
        cursor = connection.cursor()
        cursor.execute(sql_script)
        connection.commit()
        cursor.close()
        connection.close()
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import os
        
        # Input: death_insert_sql (file path from conn_filesystem)
        # Output: death_check_token (object)
        
        sql_file_path = inputs.get('death_insert_sql')
        is_empty = True
        
        if sql_file_path and os.path.exists(sql_file_path):
            with open(sql_file_path, 'r') as f:
                content = f.read().strip()
                if content:
                    is_empty = False
        
        outputs['death_check_token'] = {"is_empty": is_empty, "file_exists": os.path.exists(sql_file_path) if sql_file_path else False}
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import pandas as pd
        
        thermal_df = pd.read_csv(inputs['thermal_plants_clean_csv'])
        nuclear_df = pd.read_csv(inputs['nuclear_clean_datas_csv'])
        
        combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
        
        sql_statements = []
        for _, row in combined_df.iterrows():
            columns = ', '.join(row.index)
            values = ', '.join([f"'{str(v).replace(\"\'\", \"\'\'\")}'" if pd.notnull(v) else "NULL" for v in row.values])
            sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
        
        output_content = "\n".join(sql_statements)
        with open(outputs['plant_insert_sql'], 'w') as f:
            f.write(output_content)
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        # Configuration from io_contract
        sql_file_path = "dags/death_insert_sql" # Derived from conn_filesystem base_path and input name
        postgres_conn_id = "conn_postgres"
        
        # Read the SQL script from the filesystem
        with open(sql_file_path, 'r') as f:
            sql_query = f.read()
        
        # Execute the SQL script using the PostgresHook
        pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)
        pg_hook.run(sql_query)
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from airflow.providers.standard.hooks.filesystem import FileSystemHook
        
        # Initialize hooks
        pg_hook = PostgresHook(postgres_conn_id='conn_postgres')
        fs_hook = FileSystemHook(filesystem_conn_id='conn_filesystem')
        
        # Load SQL script from filesystem
        sql_script = fs_hook.read_file('plant_insert_sql')
        
        # Execute SQL script in Postgres
        pg_hook.run(sql_script)
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        death_raw_redis_key = inputs.get("death_raw_redis_key")
        death_insert_sql = inputs.get("death_insert_sql")
        
        # Logic to process the redis key and sql script to clean temp death files
        # Since the specific transformation logic is not provided in the JSON, 
        # we implement a deterministic placeholder that represents the state transition.
        cleaned_death_state = {
            "status": "cleaned",
            "processed_key": death_raw_redis_key,
            "applied_sql": death_insert_sql is not None
        }
        
        outputs["cleaned_death_state"] = cleaned_death_state
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        staging_end_token = {"status": "completed", "pipeline_stage": "staging_end"}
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
