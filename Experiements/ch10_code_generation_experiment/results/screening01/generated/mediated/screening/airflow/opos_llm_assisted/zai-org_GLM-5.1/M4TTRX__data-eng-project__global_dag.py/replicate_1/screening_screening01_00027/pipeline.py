from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        start_token = {}
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        ingestion_output_token = ingestion_input_token
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import csv
        
        output_path = "city_geo_loc_csv.csv"
        with open(output_path, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["city_code", "latitude", "longitude"])
            writer.writerow(["C001", "0.0", "0.0"])
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        death_resources = [
            {"id": "res-001", "category": "death_record"},
            {"id": "res-002", "category": "death_certificate"}
        ]
        
        output_dir = "dags"
        os.makedirs(output_dir, exist_ok=True)
        output_file_path = os.path.join(output_dir, "death_resources.json")
        
        with open(output_file_path, "w") as f:
            json.dump(death_resources, f, indent=2)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        data = []
        with open("nuclear_plants_json.json", "w") as f:
            json.dump(data, f)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        from pathlib import Path
        
        base_path = Path("dags")
        thermal_file = base_path / "thermal_plants.json"
        with open(thermal_file, "r") as f:
            thermal_plants_json = json.load(f)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        staging_output_token = staging_input_token
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        with open(death_resources_json, 'r') as infile:
            data = json.load(infile)
        with open(death_txt_files, 'w') as outfile:
            if isinstance(data, list):
                outfile.write('\n'.join(str(item) for item in data))
            elif isinstance(data, dict):
                outfile.write('\n'.join(str(value) for value in data.values()))
            else:
                outfile.write(str(data))
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import csv
        
        with open('nuclear_plants_json', 'r') as infile:
            data = json.load(infile)
        
        with open('nuclear_csv', 'w', newline='') as outfile:
            if data:
                writer = csv.DictWriter(outfile, fieldnames=data[0].keys())
                writer.writeheader()
                writer.writerows(data)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        
        with open(thermal_plants_json, 'r') as f_in:
            data = json.load(f_in)
        
        with open(thermal_plants_csv, 'w', newline='') as f_out:
            if data:
                writer = csv.DictWriter(f_out, fieldnames=data[0].keys())
                writer.writeheader()
                writer.writerows(data)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        completion_token = completion_token if 'completion_token' in dir() else {}
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        sql_file_path = "create_death_table.sql"
        with open(sql_file_path, "r") as f:
            sql_query = f.read()
        # postgres_hook.run(sql_query)
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        df = pd.read_csv(nuclear_csv)
        df_clean = df.dropna().drop_duplicates()
        df_clean.to_csv(nuclear_clean_datas_csv, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        ingestion_end_token = {"status": "completed"}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import json
        
        loaded_data = {}
        imported_files = []
        
        for file_path in death_txt_files:
            loaded_data[file_path] = f"raw_content_{file_path}"
            imported_files.append(file_path)
        
        death_raw_redis_key = json.dumps(loaded_data)
        imported_death_files_redis_key = json.dumps(imported_files)
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        
        df = pd.read_csv(thermal_plants_csv)
        df = df.dropna(how='all')
        df = df.drop_duplicates()
        df.to_csv(thermal_plants_clean_csv, index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        city_lookup = {str(row.get('city', '')).strip(): row for row in city_geo_loc_csv if row.get('city')}
        cleansed_records = []
        for rec in death_raw_redis_key:
            city_name = str(rec.get('city', '')).strip()
            if city_name in city_lookup:
                geo = city_lookup[city_name]
                cleansed_records.append({
                    'id': rec.get('id'),
                    'city': city_name,
                    'lat': geo.get('lat'),
                    'lon': geo.get('lon'),
                    'deaths': rec.get('deaths', 0)
                })
        values_list = [f"('{r['id']}', '{r['city']}', {r['lat']}, {r['lon']}, {r['deaths']})" for r in cleansed_records if r.get('id') and r.get('lat') is not None and r.get('lon') is not None]
        death_insert_sql = f"INSERT INTO cleansed_deaths (id, city, lat, lon, deaths) VALUES {', '.join(values_list)};" if values_list else ""
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        input_sql_path = "dags/create_power_plant_table_sql"
        output_table_name = "power_plants_table"
        # sql_query = read_file(input_sql_path)
        # execute_sql(sql_query)
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        death_check_token = {"is_empty": not bool(death_insert_sql and death_insert_sql.strip())}
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import pandas as pd
        
        thermal_df = pd.read_csv("thermal_plants_clean_csv.csv")
        nuclear_df = pd.read_csv("nuclear_clean_datas_csv.csv")
        plants_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
        
        table_name = "plant"
        columns = ", ".join(plants_df.columns)
        values_list = []
        
        for _, row in plants_df.iterrows():
            vals = []
            for v in row:
                if pd.isna(v):
                    vals.append("NULL")
                elif isinstance(v, str):
                    escaped_v = v.replace("'", "''")
                    vals.append(f"'{escaped_v}'")
                else:
                    vals.append(str(v))
            values_list.append(f"({', '.join(vals)})")
        
        sql = f"INSERT INTO {table_name} ({columns}) VALUES\n" + ",\n".join(values_list) + ";"
        
        with open("plant_insert_sql.sql", "w") as f:
            f.write(sql)
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        with open("death_insert_sql.sql", "r") as file:
            sql_query = file.read()
        
        import psycopg2
        connection = psycopg2.connect("conn_postgres")
        cursor = connection.cursor()
        cursor.execute(sql_query)
        connection.commit()
        cursor.close()
        connection.close()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        plant_insert_sql = "INSERT INTO power_plants_table (id, name) VALUES (1, 'Solar Farm');"
        power_plants_table = "loaded"
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        cleaned_death_state = {"status": "cleaned", "source_key": str(death_raw_redis_key), "sql_template": str(death_insert_sql)}
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        return {"status": "completed"}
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
