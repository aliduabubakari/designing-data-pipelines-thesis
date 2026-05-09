from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        start_token = {"status": "initialized", "task_id": "start_global"}
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        ingestion_output_token = {"status": "success", "payload": ingestion_input_token}
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import os
        import csv
        
        output_directory = "dags"
        output_filename = "city_geo_loc.csv"
        output_path = os.path.join(output_directory, output_filename)
        
        os.makedirs(output_directory, exist_ok=True)
        
        with open(output_path, mode='w', encoding='utf-8', newline='') as file_handle:
            csv_writer = csv.writer(file_handle)
            csv_writer.writerow(['city_code', 'latitude', 'longitude'])
        
        print(f"Output file created: {output_path}")
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        base_path = "dags"
        file_path = os.path.join(base_path, "death_resources_json.json")
        os.makedirs(base_path, exist_ok=True)
        output_data = {"death_resources": []}
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(output_data, f)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        
        base_path = "dags"
        output_name = "nuclear_plants_json.json"
        full_path = os.path.join(base_path, output_name)
        
        os.makedirs(base_path, exist_ok=True)
        
        payload = [
            {"plant_id": "NPP-001", "name": "Central Nuclear", "capacity_mw": 1000},
            {"plant_id": "NPP-002", "name": "Coastal Nuclear", "capacity_mw": 1200}
        ]
        
        with open(full_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, sort_keys=True)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        data = {"thermal_plants": [{"id": 1, "name": "Thermal_Unit_01", "capacity_mw": 250}]}
        base_dir = "dags"
        file_name = "thermal_plants_json.json"
        full_path = os.path.join(base_dir, file_name)
        os.makedirs(base_dir, exist_ok=True)
        with open(full_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, sort_keys=True)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        staging_output_token = globals().get('staging_input_token', {}) or {}
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        
        input_path = death_resources_json
        output_path = "death_resources_extracted.txt"
        output_lines = []
        
        with open(input_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    sorted_pairs = sorted(item.items())
                    line = ", ".join(f"{k}={str(v).replace(chr(10), ' ')}" for k, v in sorted_pairs)
                    output_lines.append(line)
                else:
                    output_lines.append(str(item))
        elif isinstance(data, dict):
            sorted_pairs = sorted(data.items())
            line = ", ".join(f"{k}={str(v).replace(chr(10), ' ')}" for k, v in sorted_pairs)
            output_lines.append(line)
        
        output_content = "\n".join(output_lines)
        
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(output_content)
        
        death_txt_files = output_path
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import csv
        
        with open(nuclear_plants_json, "r", encoding="utf-8") as input_file:
            data = json.load(input_file)
        
        if isinstance(data, dict):
            data = [data]
        
        if data:
            fieldnames = sorted(data[0].keys())
            with open(nuclear_csv, "w", encoding="utf-8", newline="") as output_file:
                writer = csv.DictWriter(output_file, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
        else:
            with open(nuclear_csv, "w", encoding="utf-8") as output_file:
                output_file.write("")
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        
        input_path = thermal_plants_json
        output_path = thermal_plants_csv
        
        with open(input_path, 'r', encoding='utf-8') as f_in:
            data = json.load(f_in)
        
        if not isinstance(data, list):
            data = [data]
        
        headers = sorted(data[0].keys()) if data else []
        
        with open(output_path, 'w', encoding='utf-8', newline='') as f_out:
            writer = csv.DictWriter(f_out, fieldnames=headers)
            writer.writeheader()
            writer.writerows(data)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        task_status = "completed"
        _ = locals().get('completion_token', None)
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        import psycopg2
        sql_file_path = os.path.join("dags", "create_death_table_sql.sql")
        with open(sql_file_path, "r", encoding="utf-8") as file_object:
            sql_query = file_object.read()
        database_connection_string = os.environ.get("CONN_POSTGRES_URI")
        database_connection = psycopg2.connect(database_connection_string)
        try:
            with database_connection.cursor() as cursor_object:
                cursor_object.execute(sql_query)
            database_connection.commit()
        finally:
            database_connection.close()
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import csv
        import os
        output_dir = os.path.dirname(nuclear_clean_datas_csv)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        with open(nuclear_csv, 'r', newline='', encoding='utf-8') as f_in:
            with open(nuclear_clean_datas_csv, 'w', newline='', encoding='utf-8') as f_out:
                reader = csv.reader(f_in)
                writer = csv.writer(f_out)
                for row in reader:
                    if any(cell.strip() for cell in row):
                        writer.writerow(row)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        import json
        ingestion_end_token = {"status": "success", "task_id": "ingestion_pipeline_end"}
        print(json.dumps(ingestion_end_token))
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import hashlib
        death_raw_redis_key = None
        imported_death_files_redis_key = None
        try:
            files = globals().get('death_txt_files', [])
            count = len(files) if isinstance(files, (list, tuple)) else 1
            digest = hashlib.md5(str(count).encode()).hexdigest()[:8]
            death_raw_redis_key = f"death:raw:{digest}"
            imported_death_files_redis_key = f"death:imported:{digest}"
        except Exception:
            pass
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import os
        import pandas as pd
        output_dir = os.path.dirname(thermal_plants_clean_csv)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)
        df = pd.read_csv(thermal_plants_csv)
        df = df.drop_duplicates()
        df = df.dropna(how='all')
        df.to_csv(thermal_plants_clean_csv, index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import csv
        import json
        import os
        
        output_dir = os.path.dirname(death_insert_sql)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        
        city_geo_map = {}
        with open(city_geo_loc_csv, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_name = row.get('city', '')
                city_geo_map[city_name] = row
        
        raw_data = death_raw_redis_key
        if raw_data is None:
            death_records = []
        elif isinstance(raw_data, str):
            try:
                death_records = json.loads(raw_data)
            except json.JSONDecodeError:
                death_records = []
        else:
            death_records = raw_data
        
        if not isinstance(death_records, list):
            death_records = [death_records]
        
        sql_lines = []
        sorted_records = sorted(death_records, key=lambda x: str(x.get('id', '')))
        
        for record in sorted_records:
            record_id = record.get('id', 'NULL')
            city = record.get('city', '')
            geo_info = city_geo_map.get(city, {})
            lat = geo_info.get('lat', 'NULL')
            lon = geo_info.get('lon', 'NULL')
            safe_city = str(city).replace("'", "''")
            line = f"INSERT INTO death_data (id, city, lat, lon) VALUES ({record_id}, '{safe_city}', {lat}, {lon});"
            sql_lines.append(line)
        
        with open(death_insert_sql, 'w', encoding='utf-8') as f:
            f.write('\n'.join(sql_lines))
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        fs_base_path = "dags"
        input_file_name = "create_power_plant_table_sql.sql"
        file_path = os.path.join(fs_base_path, input_file_name)
        
        with open(file_path, "r", encoding="utf-8") as file_handle:
            sql_statement = file_handle.read()
        
        postgres_hook = PostgresHook(postgres_conn_id="conn_postgres")
        postgres_hook.run(sql_statement)
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import os
        _path = death_insert_sql
        _valid = _path and os.path.isfile(_path) and os.path.getsize(_path) > 0
        death_check_token = {"passed": _valid, "path": _path}
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import csv
        
        input_paths = [thermal_plants_clean_csv, nuclear_clean_datas_csv]
        output_path = plant_insert_sql
        accumulated_rows = []
        headers = None
        
        for path in input_paths:
            with open(path, "r", newline="", encoding="utf-8") as csvfile:
                reader = csv.DictReader(csvfile)
                if headers is None:
                    headers = reader.fieldnames
                for row in reader:
                    accumulated_rows.append(row)
        
        if headers:
            with open(output_path, "w", encoding="utf-8") as sqlfile:
                column_names = ", ".join(headers)
                for row in accumulated_rows:
                    values = []
                    for h in headers:
                        val = row.get(h)
                        if val is None:
                            values.append("NULL")
                        else:
                            values.append("'" + str(val).replace("'", "''") + "'")
                    sqlfile.write("INSERT INTO plants ({}) VALUES ({});\n".format(column_names, ", ".join(values)))
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        with open(death_insert_sql, 'r', encoding='utf-8') as sql_file:
            query = sql_file.read()
        cursor = conn_postgres.cursor()
        try:
            cursor.execute(query)
            conn_postgres.commit()
        finally:
            cursor.close()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import os
        import psycopg2
        
        sql_path = os.getenv('INPUT_PLANT_INSERT_SQL')
        db_config = {
            'host': os.getenv('CONN_POSTGRES_HOST'),
            'database': os.getenv('CONN_POSTGRES_DATABASE'),
            'user': os.getenv('CONN_POSTGRES_USER'),
            'password': os.getenv('CONN_POSTGRES_PASSWORD')
        }
        
        if not sql_path or not all(db_config.values()):
            raise EnvironmentError("Missing required environment variables for task execution")
        
        with open(sql_path, 'r') as f:
            sql_query = f.read()
        
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor() as cur:
                cur.execute(sql_query)
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        _input_redis = locals().get('death_raw_redis_key', {})
        _input_sql = locals().get('death_insert_sql', "")
        _record_count = len(_input_redis.get("records", [])) if isinstance(_input_redis, dict) else 0
        _sql_valid = isinstance(_input_sql, str) and "INSERT" in _input_sql.upper()
        cleaned_death_state = {
            "task_id": "staging_pipeline_clean_tmp_death_files",
            "status": "completed",
            "source_redis": bool(_input_redis),
            "source_sql": _sql_valid,
            "records_processed": _record_count,
            "integrations": ["conn_filesystem", "conn_redis"]
        }
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        staging_end_token = {"status": "completed", "stage": "staging"}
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
