from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        import json; print(json.dumps({"start_token": "global_start"}))
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        ingestion_output_token = ingestion_input_token if isinstance(ingestion_input_token, (dict, list)) else {}
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import csv
        import os
        
        output_path = os.path.join("dags", "city_geo_loc_csv.csv")
        data = [["city_code", "location"], ["NYC", "New York"], ["LAX", "Los Angeles"]]
        with open(output_path, "w", newline="") as f:
            csv.writer(f).writerows(data)
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        resources = [
            {"id": "DR001", "title": "End-of-Life Care Guide", "category": "medical"},
            {"id": "DR002", "title": "Funeral Planning Checklist", "category": "administrative"},
            {"id": "DR003", "title": "Grief Counseling Resources", "category": "mental_health"}
        ]
        
        output_dir = "dags"
        output_file = os.path.join(output_dir, "death_resources_json.json")
        
        os.makedirs(output_dir, exist_ok=True)
        
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(resources, f, indent=2, ensure_ascii=False)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        from pathlib import Path
        
        data = [{"id": 1, "name": "Nuclear Plant A", "type": "PWR", "status": "active"}]
        output_path = Path("dags") / "nuclear_plants.json"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("w") as f:
            json.dump(data, f, indent=2)
        print(f"Successfully wrote {output_path}")
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        import os
        
        output_dir = "dags"
        output_path = os.path.join(output_dir, "thermal_plants_json.json")
        os.makedirs(output_dir, exist_ok=True)
        
        data = {"thermal_plants": [{"id": 1, "name": "SampleThermal", "temperature_celsius": 25.0}]}
        
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        import json
        import os
        raw = os.environ.get("staging_input_token", "{}")
        try:
            input_data = json.loads(raw)
        except json.JSONDecodeError:
            input_data = {}
        output_data = {"staged": True, "payload": input_data}
        print(json.dumps(output_data))
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        from pathlib import Path
        
        base_path = Path("dags")
        input_file = base_path / "death_resources_json"
        output_file = base_path / "death_txt_files"
        
        if input_file.exists():
            with input_file.open("r", encoding="utf-8") as f:
                data = json.load(f)
            output_file.parent.mkdir(parents=True, exist_ok=True)
            with output_file.open("w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        else:
            output_file.parent.mkdir(parents=True, exist_ok=True)
            output_file.write_text("[]")
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json, csv, os
        base = "dags"
        in_path = os.path.join(base, "nuclear_plants_json")
        out_path = os.path.join(base, "nuclear_csv")
        with open(in_path, "r") as f:
            records = json.load(f)
        if isinstance(records, dict):
            records = [records]
        if records:
            with open(out_path, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=records[0].keys())
                writer.writeheader()
                writer.writerows(records)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import csv
        import os
        
        base_path = "dags"
        input_file = os.path.join(base_path, "thermal_plants.json")
        output_file = os.path.join(base_path, "thermal_plants.csv")
        
        with open(input_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        
        records = data if isinstance(data, list) else [data]
        
        if records:
            fieldnames = records[0].keys()
            with open(output_file, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(records)
        else:
            open(output_file, "w", encoding="utf-8").close()
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        completion_token = completion_token if 'completion_token' in locals() else None
        if completion_token is not None:
            pass
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        import psycopg2
        
        sql_path = os.path.join("dags", "create_death_table_sql")
        with open(sql_path, "r") as f:
            query = f.read().strip()
        
        conn = psycopg2.connect(
            host=os.environ.get("POSTGRES_HOST", "localhost"),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            dbname=os.environ.get("POSTGRES_DB", "postgres"),
            user=os.environ.get("POSTGRES_USER", "postgres"),
            password=os.environ.get("POSTGRES_PASSWORD", "")
        )
        try:
            cur = conn.cursor()
            cur.execute(query)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import csv
        import os
        
        base_dir = "dags"
        input_path = os.path.join(base_dir, "nuclear.csv")
        output_path = os.path.join(base_dir, "nuclear_clean_datas.csv")
        
        with open(input_path, newline='', encoding='utf-8') as f_in:
            reader = csv.DictReader(f_in)
            rows = list(reader)
        
        seen = set()
        cleaned_rows = []
        for row in rows:
            row_key = tuple(row.values())
            if row_key not in seen:
                seen.add(row_key)
                cleaned_row = {k: (v.strip() if isinstance(v, str) else v) for k, v in row.items()}
                cleaned_rows.append(cleaned_row)
        
        with open(output_path, 'w', newline='', encoding='utf-8') as f_out:
            if cleaned_rows:
                writer = csv.DictWriter(f_out, fieldnames=cleaned_rows[0].keys())
                writer.writeheader()
                writer.writerows(cleaned_rows)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        ingestion_end_token = {"status": "completed", "pipeline_id": "ingestion_pipeline_end"}
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import redis
        import json
        
        file_path = os.path.join("dags", "death_txt_files.txt")
        with open(file_path, "r", encoding="utf-8") as f:
            raw_content = f.read()
        
        client = redis.Redis(host="localhost", port=6379, db=0)
        client.set("death_raw_redis_key", raw_content)
        client.set("imported_death_files_redis_key", json.dumps([os.path.basename(file_path)]))
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import csv
        import os
        
        input_path = os.path.join("dags", "thermal_plants_csv")
        output_path = os.path.join("dags", "thermal_plants_clean_csv")
        
        with open(input_path, "r", newline="") as fin, open(output_path, "w", newline="") as fout:
            reader = csv.reader(fin)
            writer = csv.writer(fout)
            for row in reader:
                writer.writerow([cell.strip() if isinstance(cell, str) else cell for cell in row])
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import json
        import csv
        import os
        
        death_raw = os.environ.get("death_raw_redis_key", "[]")
        records = json.loads(death_raw) if death_raw else []
        
        geo_map = {}
        csv_path = os.environ.get("city_geo_loc_csv", "")
        if csv_path:
            with open(csv_path, "r", newline="") as f:
                for row in csv.DictReader(f):
                    city = row.get("city", "").strip()
                    if city:
                        geo_map[city] = row
        
        sql_lines = []
        for rec in records:
            city = rec.get("city", "").strip()
            geo = geo_map.get(city, {})
            lat = geo.get("latitude", "NULL")
            lon = geo.get("longitude", "NULL")
            date_val = rec.get("date", "1970-01-01")
            name = str(rec.get("name", "")).replace("'", "''")
            sql_lines.append(f"INSERT INTO death_data (name, date, latitude, longitude) VALUES ('{name}', '{date_val}', {lat}, {lon});")
        
        out_path = os.environ.get("death_insert_sql", "death_insert.sql")
        with open(out_path, "w") as f:
            f.write("\n".join(sql_lines))
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        import psycopg2
        
        sql_path = os.path.join("dags", "create_power_plant_table_sql")
        with open(sql_path, "r") as f:
            sql = f.read()
        
        conn = psycopg2.connect(os.environ.get("POSTGRES_CONN", "dbname=postgres user=postgres"))
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
        cur.close()
        conn.close()
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        from pathlib import Path
        
        base_path = "dags"
        input_file = "death_insert_sql"
        file_path = Path(base_path) / input_file
        
        content = file_path.read_text().strip() if file_path.exists() else ""
        is_empty = len(content) == 0
        has_sql = any(kw in content.upper() for kw in ["SELECT", "INSERT", "CREATE", "DELETE", "UPDATE"])
        status = "passed" if (not is_empty and has_sql) else "failed"
        
        death_check_token = {
            "status": status,
            "file": input_file,
            "length": len(content),
            "is_empty": is_empty,
            "valid_sql": has_sql
        }
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import csv
        from pathlib import Path
        
        base = Path("dags")
        inputs = [base / "thermal_plants_clean_csv.csv", base / "nuclear_clean_datas_csv.csv"]
        output = base / "plant_insert_sql.sql"
        
        rows = []
        for f in inputs:
            if f.exists():
                with open(f, newline='', encoding='utf-8') as fh:
                    rows.extend(csv.DictReader(fh))
        
        if rows:
            headers = list(rows[0].keys())
            cols = ", ".join(headers)
            with open(output, 'w', encoding='utf-8') as sql:
                for row in rows:
                    vals = ", ".join([f"'{str(v).replace(chr(39), chr(39)+chr(39))}'" for v in row.values()])
                    sql.write(f"INSERT INTO plants ({cols}) VALUES ({vals});\n")
        else:
            with open(output, 'w', encoding='utf-8') as sql:
                sql.write("-- Empty dataset\n")
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        import psycopg2
        
        sql_path = os.path.join("dags", "death_insert_sql")
        with open(sql_path, "r") as f:
            query = f.read()
        
        conn = psycopg2.connect(
            host=os.environ.get("PG_HOST", "localhost"),
            port=int(os.environ.get("PG_PORT", "5432")),
            dbname=os.environ.get("PG_DB", "postgres"),
            user=os.environ.get("PG_USER", "postgres"),
            password=os.environ.get("PG_PASS", "")
        )
        try:
            with conn.cursor() as cur:
                cur.execute(query)
            conn.commit()
        finally:
            conn.close()
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import os
        import psycopg2
        from pathlib import Path
        
        sql_path = Path("plant_insert_sql")
        sql_query = sql_path.read_text()
        
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT") or 5432),
            dbname=os.getenv("POSTGRES_DB", "postgres"),
            user=os.getenv("POSTGRES_USER", "postgres"),
            password=os.getenv("POSTGRES_PASSWORD", "")
        )
        try:
            with conn.cursor() as cur:
                cur.execute(sql_query)
                conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import redis
        import json
        import os
        
        redis_client = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)
        raw_json = redis_client.get(death_raw_redis_key)
        records = json.loads(raw_json) if raw_json else []
        
        sql_path = os.path.join('dags', death_insert_sql)
        with open(sql_path, 'r') as f:
            sql_content = f.read()
        
        cleaned_records = [{k: v for k, v in record.items() if v is not None and v != ''} for record in records]
        cleaned_death_state = json.dumps(cleaned_records)
        print(cleaned_death_state)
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
