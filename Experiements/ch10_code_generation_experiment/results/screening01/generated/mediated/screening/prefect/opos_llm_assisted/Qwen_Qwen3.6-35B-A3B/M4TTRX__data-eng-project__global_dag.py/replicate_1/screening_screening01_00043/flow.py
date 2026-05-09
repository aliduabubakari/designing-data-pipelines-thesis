from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    import json
    print(json.dumps({"start_token": "start_global_initialized"}))
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = ingestion_input_token.copy() if isinstance(ingestion_input_token, dict) else ingestion_input_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import os
    
    base_path = "dags"
    file_name = "city_geo_loc_csv.csv"
    output_path = os.path.join(base_path, file_name)
    os.makedirs(base_path, exist_ok=True)
    
    data = [
        ["city_code", "latitude", "longitude"],
        ["NYC", 40.7128, -74.0060],
        ["LAX", 34.0522, -118.2437],
        ["CHI", 41.8781, -87.6298]
    ]
    
    with open(output_path, "w", newline="") as f:
        csv.writer(f).writerows(data)

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    output_path = os.path.join("dags", "death_resources_json.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    death_resources = [
        {"id": 1, "name": "National Suicide Prevention Lifeline", "contact": "988"},
        {"id": 2, "name": "Crisis Text Line", "contact": "741741"},
        {"id": 3, "name": "Veterans Crisis Line", "contact": "988"}
    ]
    
    with open(output_path, "w") as f:
        json.dump(death_resources, f, indent=2)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    os.makedirs("dags", exist_ok=True)
    output_path = "dags/nuclear_plants_json"
    data = {"nuclear_plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    from pathlib import Path
    
    data = {"thermal_plants": []}
    output_path = Path("dags/thermal_plants.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w") as f:
        json.dump(data, f, indent=2)

@task
def staging_pipeline():
    staging_output_token = staging_input_token
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    from pathlib import Path
    
    base_path = Path("dags")
    input_path = base_path / "death_resources.json"
    output_path = base_path / "death_txt_files"
    
    with input_path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    
    with output_path.open("w", encoding="utf-8") as f:
        f.write(json.dumps(data, indent=2, ensure_ascii=False))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    from pathlib import Path
    
    base_dir = Path("dags")
    input_file = base_dir / "nuclear_plants.json"
    output_file = base_dir / "nuclear.csv"
    
    with open(input_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    if isinstance(data, dict):
        data = [data]
    
    if data:
        fieldnames = data[0].keys()
        with open(output_file, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json, csv, os
    base = "dags"
    inp = os.path.join(base, "thermal_plants.json")
    out = os.path.join(base, "thermal_plants.csv")
    with open(inp, "r", encoding="utf-8") as f:
        data = json.load(f)
    records = data if isinstance(data, list) else [data]
    if records:
        with open(out, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=records[0].keys())
            w.writeheader()
            w.writerows(records)
    else:
        open(out, "w", encoding="utf-8").close()
    return python_task

@task
def end_global():
    import logging
    logger = logging.getLogger(__name__)
    logger.info("Global completion token received: %s", completion_token)
    return python_task

@task
def staging_pipeline_create_death_table():
    import os
    import psycopg2
    
    sql_path = os.path.join("dags", "create_death_table_sql")
    with open(sql_path, "r") as f:
        sql_script = f.read()
    
    conn = psycopg2.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", 5432)),
        dbname=os.environ.get("DB_NAME", "postgres"),
        user=os.environ.get("DB_USER", "postgres"),
        password=os.environ.get("DB_PASSWORD", "")
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql_script)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    import os
    
    base_path = "dags"
    input_file = os.path.join(base_path, "nuclear.csv")
    output_file = os.path.join(base_path, "nuclear_clean_datas.csv")
    
    df = pd.read_csv(input_file)
    df = df.drop_duplicates().dropna()
    df.to_csv(output_file, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "completed", "pipeline": "ingestion", "message": "Ingestion pipeline finished successfully"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import redis
    import json
    from pathlib import Path
    
    input_path = Path("dags") / "death_txt_files"
    with open(input_path, "r", encoding="utf-8") as f:
        raw_data = f.read()
    
    r = redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)
    r.set("death_raw_redis_key", raw_data)
    r.set("imported_death_files_redis_key", json.dumps([input_path.name]))
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    import os
    
    base_path = "dags"
    input_file = os.path.join(base_path, "thermal_plants.csv")
    output_file = os.path.join(base_path, "thermal_plants_clean.csv")
    
    df = pd.read_csv(input_file)
    df = df.dropna()
    df.to_csv(output_file, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import pandas as pd
    import redis
    import os
    
    redis_key = os.environ.get("death_raw_redis_key", "death_raw")
    csv_path = os.environ.get("city_geo_loc_csv", "city_geo_loc.csv")
    output_path = os.environ.get("death_insert_sql", "death_insert.sql")
    
    r = redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), port=int(os.environ.get("REDIS_PORT", 6379)), db=0)
    raw_bytes = r.get(redis_key)
    death_df = pd.read_json(raw_bytes) if raw_bytes else pd.DataFrame()
    
    geo_df = pd.read_csv(csv_path) if os.path.exists(csv_path) else pd.DataFrame()
    
    if not death_df.empty and not geo_df.empty:
        death_df = death_df.merge(geo_df, on="city", how="left")
        death_df = death_df.dropna(subset=["city"]).drop_duplicates()
    
    sql_lines = []
    if not death_df.empty:
        cols = death_df.columns.tolist()
        for _, row in death_df.iterrows():
            vals = []
            for c in cols:
                v = row[c]
                if pd.isna(v):
                    vals.append("NULL")
                elif isinstance(v, str):
                    vals.append(f"'{v.replace(chr(39), chr(39)+chr(39))}'")
                else:
                    vals.append(str(v))
            sql_lines.append(f"INSERT INTO death_data ({', '.join(cols)}) VALUES ({', '.join(vals)});")
    
    with open(output_path, "w") as f:
        f.write("\n".join(sql_lines))
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    import os
    from pathlib import Path
    import psycopg2
    
    sql_path = Path(os.environ.get("BASE_PATH", "dags")) / "create_power_plant_table_sql"
    sql_script = sql_path.read_text().strip()
    
    conn = psycopg2.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", 5432)),
        dbname=os.environ.get("PG_DB", "postgres"),
        user=os.environ.get("PG_USER", "postgres"),
        password=os.environ.get("PG_PASSWORD", "")
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql_script)
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()

@task
def staging_pipeline_death_emptiness_check():
    import os
    input_path = os.path.join("dags", "death_insert_sql")
    is_empty = True
    if os.path.isfile(input_path):
        with open(input_path, "r", encoding="utf-8") as f:
            is_empty = not f.read().strip()
    death_check_token = {"is_empty": is_empty, "status": "verified"}
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import csv
    import os
    
    thermal_path = "thermal_plants_clean_csv.csv"
    nuclear_path = "nuclear_clean_datas_csv.csv"
    output_path = "plant_insert_sql.sql"
    
    rows = []
    for path in [thermal_path, nuclear_path]:
        with open(path, "r", newline="", encoding="utf-8") as f:
            rows.extend(csv.DictReader(f))
    
    if rows:
        cols = list(rows[0].keys())
        vals = []
        for r in rows:
            row_vals = []
            for c in cols:
                v = r.get(c, "")
                if v is None or v == "":
                    row_vals.append("NULL")
                elif isinstance(v, str):
                    row_vals.append("'" + v.replace("'", "''") + "'")
                else:
                    row_vals.append(str(v))
            vals.append("(" + ", ".join(row_vals) + ")")
        sql = "INSERT INTO plants (" + ", ".join(cols) + ") VALUES " + ", ".join(vals) + ";"
        with open(output_path, "w", encoding="utf-8") as out:
            out.write(sql)
    else:
        with open(output_path, "w", encoding="utf-8") as out:
            out.write("-- No data to insert\n")
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    import os
    import psycopg2
    from pathlib import Path
    
    sql_path = Path(os.environ.get("BASE_PATH", "dags")) / "death_insert_sql"
    with open(sql_path, "r") as f:
        query = f.read().strip()
    
    conn = psycopg2.connect(os.environ.get("DATABASE_URL", "postgresql://localhost:5432/postgres"))
    try:
        with conn.cursor() as cur:
            cur.execute(query)
        conn.commit()
    finally:
        conn.close()

@task
def staging_pipeline_store_plants_in_postgres():
    import os
    import psycopg2
    from pathlib import Path
    
    sql_path = Path(os.environ.get("DAGS_DIR", "dags")) / "plant_insert_sql"
    with open(sql_path, "r") as f:
        sql_script = f.read().strip()
    
    if not sql_script:
        raise ValueError("SQL file is empty")
    
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ.get("POSTGRES_DB", "postgres"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres")
    )
    cur = conn.cursor()
    cur.execute(sql_script)
    conn.commit()
    cur.close()
    conn.close()

@task
def staging_pipeline_clean_tmp_death_files():
    import json
    import os
    import redis
    
    r = redis.Redis(host='localhost', port=6379, db=0)
    raw_bytes = r.get(death_raw_redis_key)
    raw_data = json.loads(raw_bytes) if raw_bytes else []
    
    sql_path = os.path.join("dags", death_insert_sql)
    with open(sql_path, 'r', encoding='utf-8') as f:
        sql_content = f.read()
    
    cleaned_records = [
        {k: v.strip() if isinstance(v, str) else v for k, v in record.items()}
        for record in raw_data if isinstance(record, dict)
    ]
    
    cleaned_death_state = {
        "records": cleaned_records,
        "sql_loaded": bool(sql_content),
        "status": "success"
    }
    
    print(json.dumps(cleaned_death_state))
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "completed", "task_id": "staging_pipeline_staging_end"}
    return python_task

@flow
def global_dag():
    start_global_future = start_global.submit()
    ingestion_pipeline_future = ingestion_pipeline.submit(wait_for=[start_global_future])
    ingestion_pipeline_get_city_code_geo_future = ingestion_pipeline_get_city_code_geo.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_death_resource_list_future = ingestion_pipeline_get_death_resource_list.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_nuclear_json_future = ingestion_pipeline_get_nuclear_json.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_thermal_json_future = ingestion_pipeline_get_thermal_json.submit(wait_for=[ingestion_pipeline_future])
    staging_pipeline_future = staging_pipeline.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_death_resources_future = ingestion_pipeline_get_death_resources.submit(wait_for=[ingestion_pipeline_get_death_resource_list_future])
    ingestion_pipeline_get_nuclear_data_future = ingestion_pipeline_get_nuclear_data.submit(wait_for=[ingestion_pipeline_get_nuclear_json_future])
    ingestion_pipeline_get_thermal_data_future = ingestion_pipeline_get_thermal_data.submit(wait_for=[ingestion_pipeline_get_thermal_json_future])
    end_global_future = end_global.submit(wait_for=[staging_pipeline_future])
    staging_pipeline_create_death_table_future = staging_pipeline_create_death_table.submit(wait_for=[staging_pipeline_future])
    staging_pipeline_import_nuclear_clean_data_future = staging_pipeline_import_nuclear_clean_data.submit(wait_for=[staging_pipeline_future])
    ingestion_pipeline_end_future = ingestion_pipeline_end.submit(wait_for=[ingestion_pipeline_get_city_code_geo_future, ingestion_pipeline_get_death_resources_future, ingestion_pipeline_get_nuclear_data_future, ingestion_pipeline_get_thermal_data_future])
    staging_pipeline_load_data_from_ingestion_future = staging_pipeline_load_data_from_ingestion.submit(wait_for=[staging_pipeline_create_death_table_future])
    staging_pipeline_import_thermal_clean_data_future = staging_pipeline_import_thermal_clean_data.submit(wait_for=[staging_pipeline_future, staging_pipeline_import_nuclear_clean_data_future])
    staging_pipeline_cleanse_death_data_future = staging_pipeline_cleanse_death_data.submit(wait_for=[staging_pipeline_load_data_from_ingestion_future])
    staging_pipeline_create_power_plants_table_future = staging_pipeline_create_power_plants_table.submit(wait_for=[staging_pipeline_future, staging_pipeline_import_thermal_clean_data_future])
    staging_pipeline_death_emptiness_check_future = staging_pipeline_death_emptiness_check.submit(wait_for=[staging_pipeline_cleanse_death_data_future])
    staging_pipeline_create_plant_persist_sql_query_future = staging_pipeline_create_plant_persist_sql_query.submit(wait_for=[staging_pipeline_create_power_plants_table_future])
    staging_pipeline_store_deaths_in_postgres_future = staging_pipeline_store_deaths_in_postgres.submit(wait_for=[staging_pipeline_death_emptiness_check_future])
    staging_pipeline_store_plants_in_postgres_future = staging_pipeline_store_plants_in_postgres.submit(wait_for=[staging_pipeline_create_plant_persist_sql_query_future])
    staging_pipeline_clean_tmp_death_files_future = staging_pipeline_clean_tmp_death_files.submit(wait_for=[staging_pipeline_store_deaths_in_postgres_future])
    staging_pipeline_staging_end_future = staging_pipeline_staging_end.submit(wait_for=[staging_pipeline_death_emptiness_check_future, staging_pipeline_store_plants_in_postgres_future, staging_pipeline_clean_tmp_death_files_future])

if __name__ == '__main__':
    global_dag()