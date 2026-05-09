from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    start_token = {"status": "started", "token": "global_start"}
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = ingestion_input_token.copy()
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import os
    
    output_path = "city_geo_loc_csv.csv"
    
    # Ensure deterministic, minimal content
    with open(output_path, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(["city_code", "latitude", "longitude"])
        writer.writerow(["NYC", "40.7128", "-74.0060"])

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    # Define output path based on integration and contract
    output_path = "dags/death_resources.json"
    
    # Generate a minimal deterministic list of death resources (example structure)
    death_resources = [
        {"id": "death_001", "name": "Resource A", "type": "document"},
        {"id": "death_002", "name": "Resource B", "type": "record"},
    ]
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Write output deterministically
    with open(output_path, "w") as f:
        json.dump(death_resources, f, indent=2, sort_keys=True)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    # Define output path based on integration and contract
    output_path = os.path.join("dags", "nuclear_plants_json")
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Write minimal deterministic JSON content
    with open(output_path, "w") as f:
        json.dump([], f)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_path = "thermal_plants.json"
    data = {"thermal_plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def staging_pipeline():
    staging_output_token = staging_input_token.copy()
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    import os
    
    # Read input file path from environment or predefined path (assumed available in context)
    input_path = os.environ.get("death_resources_json")
    output_path = os.environ.get("death_txt_files")
    
    # Safely read and parse JSON input
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Extract text content (assuming top-level list of strings or objects with 'text' field)
    if isinstance(data, list):
        if all(isinstance(item, str) for item in data):
            texts = data
        elif all(isinstance(item, dict) and "text" in item for item in data):
            texts = [item["text"] for item in data]
        else:
            texts = []
    else:
        texts = []
    
    # Write concatenated text output
    with open(output_path, "w") as f:
        f.write("\n".join(texts))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    from pathlib import Path
    
    # Input and output paths (assumed to be provided by the orchestration environment)
    input_path = Path("nuclear_plants_json")
    output_path = Path("nuclear_csv")
    
    # Read JSON input
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    # Ensure data is a list of records
    if not isinstance(data, list):
        data = [data]
    
    # Extract fieldnames from the first record if available
    if data:
        fieldnames = list(data[0].keys())
    else:
        fieldnames = []
    
    # Write CSV output
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    from pathlib import Path
    
    # Input and output file paths (assumed to be in a shared filesystem context)
    input_path = Path("thermal_plants_json")
    output_path = Path("thermal_plants_csv")
    
    # Read JSON input
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Ensure data is a list of records
    if not isinstance(data, list):
        data = [data]
    
    # Extract fieldnames from the first record if available
    if data:
        fieldnames = data[0].keys()
    else:
        fieldnames = []
    
    # Write CSV output
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    return python_task

@task
def end_global():
    # Minimal safe Python statements for the 'End Global' task
    pass
    return python_task

@task
def staging_pipeline_create_death_table():
    sql_file_path = "/dags/create_death_table_sql.sql"
    with open(sql_file_path, "r") as f:
        sql_statement = f.read().strip()
    # sql_statement is now ready for execution against conn_postgres
    # Output table 'deaths_table' will be created in conn_postgres upon execution

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    
    # Load input CSV file
    df = pd.read_csv("nuclear_csv")
    
    # Ensure minimal, deterministic cleaning (e.g., drop rows with any nulls)
    df_clean = df.dropna()
    
    # Save cleaned data to output CSV file
    df_clean.to_csv("nuclear_clean_datas_csv", index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "success", "message": "Ingestion pipeline completed."}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import json
    from pathlib import Path
    
    # Input: death_txt_files (file path from filesystem)
    input_file_path = os.environ.get("death_txt_files")
    if not input_file_path or not Path(input_file_path).is_file():
        raise FileNotFoundError(f"Input file not found: {input_file_path}")
    
    # Read raw data
    with open(input_file_path, "r", encoding="utf-8") as f:
        raw_data = f.read()
    
    # Output keys for Redis
    death_raw_redis_key = "death_raw_data"
    imported_death_files_redis_key = "imported_death_files"
    
    # Store outputs as environment variables or write to well-known paths
    # (Prefect or orchestrator will handle Redis publishing based on io_contract)
    os.environ["death_raw_redis_key"] = death_raw_redis_key
    os.environ["imported_death_files_redis_key"] = imported_death_files_redis_key
    
    # Write raw data to a temporary output file for the orchestrator to pick up
    output_dir = Path("/tmp/outputs")
    output_dir.mkdir(exist_ok=True)
    
    with open(output_dir / "death_raw_data.txt", "w", encoding="utf-8") as f:
        f.write(raw_data)
    
    with open(output_dir / "imported_death_files.txt", "w", encoding="utf-8") as f:
        f.write(input_file_path)
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    
    # Load input CSV file
    df = pd.read_csv("thermal_plants_csv")
    
    # Perform minimal deterministic cleaning (e.g., drop rows with all NaN, strip whitespace from string columns)
    df = df.dropna(how='all')
    df = df.apply(lambda x: x.str.strip() if x.dtype == "object" else x)
    
    # Save cleaned output CSV file
    df.to_csv("thermal_plants_clean_csv", index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import csv
    import json
    import os
    from typing import Any, Dict, List
    
    # Simulate reading raw death data from Redis (as a dict)
    death_raw_redis_key: Dict[str, Any] = json.loads(os.environ.get("death_raw_redis_key", "{}"))
    
    # Simulate reading city geo-location data from CSV file
    city_geo_loc_csv: str = os.environ.get("city_geo_loc_csv", "")
    city_geo_map: Dict[str, Dict[str, str]] = {}
    if city_geo_loc_csv and os.path.exists(city_geo_loc_csv):
        with open(city_geo_loc_csv, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_geo_map[row.get("city", "").lower()] = row
    
    # Cleanse death records
    cleaned_records: List[Dict[str, Any]] = []
    for record in death_raw_redis_key.get("records", []):
        city = record.get("city", "").lower()
        geo_info = city_geo_map.get(city, {})
        cleansed_record = {
            "id": record.get("id"),
            "name": record.get("name"),
            "city": city,
            "lat": geo_info.get("lat"),
            "lon": geo_info.get("lon"),
            "date_of_death": record.get("date_of_death"),
        }
        cleaned_records.append(cleansed_record)
    
    # Generate SQL INSERT statements
    death_insert_sql: str = os.environ.get("death_insert_sql", "death_insert.sql")
    with open(death_insert_sql, mode="w", encoding="utf-8") as f:
        f.write("BEGIN;\n")
        for r in cleaned_records:
            values = ", ".join(
                "NULL" if v is None else f"'{str(v).replace(\"'\", \"''\")}'"
                for v in [r["id"], r["name"], r["city"], r["lat"], r["lon"], r["date_of_death"]]
            )
            f.write(f"INSERT INTO death_clean (id, name, city, lat, lon, date_of_death) VALUES ({values});\n")
        f.write("COMMIT;\n")
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    sql_file_path = "/dags/create_power_plant_table_sql"
    with open(sql_file_path, "r") as f:
        sql_statement = f.read().strip()
    result = sql_statement

@task
def staging_pipeline_death_emptiness_check():
    import json
    import os
    
    # Read input file path from environment or predefined path (assumed available in context)
    input_path = os.environ.get("death_insert_sql")
    
    # Safely read and check if the SQL file is empty or contains only whitespace
    with open(input_path, "r") as f:
        content = f.read()
    
    # Output token indicating whether the file is empty
    death_check_token = {"is_empty": not content.strip()}
    
    # Serialize output for downstream consumption (e.g., to a known output path or stdout)
    output_json = json.dumps(death_check_token)
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import csv
    import os
    
    # Read thermal plants CSV
    with open('thermal_plants_clean_csv', 'r', encoding='utf-8') as f:
        thermal_reader = csv.DictReader(f)
        thermal_rows = list(thermal_reader)
    
    # Read nuclear plants CSV
    with open('nuclear_clean_datas_csv', 'r', encoding='utf-8') as f:
        nuclear_reader = csv.DictReader(f)
        nuclear_rows = list(nuclear_reader)
    
    # Combine rows
    all_rows = thermal_rows + nuclear_rows
    
    # Generate SQL INSERT statements
    sql_statements = []
    for row in all_rows:
        columns = ', '.join(row.keys())
        values = ', '.join(f"'{v.replace(\"'\", \"''\")}'" if isinstance(v, str) else str(v) for v in row.values())
        sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    
    # Write output SQL file
    with open('plant_insert_sql', 'w', encoding='utf-8') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    from pathlib import Path
    
    # Read SQL file from filesystem
    sql_file_path = Path("/dags/death_insert_sql")
    with open(sql_file_path, "r") as f:
        sql_query = f.read()
    
    # Execute SQL against PostgreSQL (assumes external execution context handles connection)
    # No side effects: only reads file and prepares query string
    sql_query = sql_query.strip()

@task
def staging_pipeline_store_plants_in_postgres():
    from pathlib import Path
    import psycopg2
    
    # Read SQL file from filesystem
    sql_file_path = Path("dags") / "plant_insert_sql"
    with open(sql_file_path, "r") as f:
        insert_sql = f.read()
    
    # Connect to PostgreSQL and execute SQL
    with psycopg2.connect(dsn="postgresql://") as conn:
        with conn.cursor() as cur:
            cur.execute(insert_sql)
        conn.commit()

@task
def staging_pipeline_clean_tmp_death_files():
    import os
    import json
    import redis
    from pathlib import Path
    
    # Assume connections are injected via environment or context
    redis_client = redis.Redis.from_url(os.environ.get("CONN_REDIS_URL", "redis://localhost:6379/0"))
    filesystem_base = Path(os.environ.get("CONN_FILESYSTEM_BASE", "./dags"))
    
    # Input retrieval
    death_raw_redis_key = os.environ.get("DEATH_RAW_REDIS_KEY")
    death_insert_sql_path = filesystem_base / os.environ.get("DEATH_INSERT_SQL_PATH", "")
    
    # Read SQL file if it exists
    sql_content = ""
    if death_insert_sql_path.exists():
        with open(death_insert_sql_path, "r") as f:
            sql_content = f.read()
    
    # Clean state logic (minimal deterministic example)
    cleaned_death_state = {
        "redis_key_used": bool(death_raw_redis_key),
        "sql_file_exists": death_insert_sql_path.exists(),
        "sql_file_size": len(sql_content),
        "status": "cleaned"
    }
    
    # Output assignment (to be captured by orchestrator)
    output_cleaned_death_state = json.dumps(cleaned_death_state)
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "success", "message": "Staging pipeline completed"}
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