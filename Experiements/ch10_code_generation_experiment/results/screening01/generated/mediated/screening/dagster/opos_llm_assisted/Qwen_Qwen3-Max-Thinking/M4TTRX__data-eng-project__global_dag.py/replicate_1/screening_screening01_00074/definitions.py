from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    start_token = {"status": "started"}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    ingestion_output_token = ingestion_input_token.copy()
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import os
    import csv
    import json
    
    # Define output path from integration config (filesystem)
    output_path = os.path.join("dags", "city_geo_loc_csv.csv")
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Write minimal deterministic CSV content
    with open(output_path, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(["city_code", "latitude", "longitude"])
        writer.writerow(["NYC", "40.7128", "-74.0060"])
        writer.writerow(["LON", "51.5074", "-0.1278"])
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    # Define output path based on integration and contract
    output_path = os.path.join("dags", "death_resources_json")
    
    # Generate a minimal deterministic JSON list (example placeholder data)
    death_resources = []
    
    # Write output to file in JSON format
    with open(output_path, "w") as f:
        json.dump(death_resources, f)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    
    # Define output path based on integration and contract
    output_path = "dags/nuclear_plants_json"
    
    # Ensure the directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Write minimal deterministic JSON content
    with open(output_path, "w") as f:
        json.dump([], f)
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    import os
    
    # Define output path based on integration and contract
    output_path = "dags/thermal_plants_json.json"
    
    # Ensure the directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Write minimal deterministic JSON content
    with open(output_path, "w") as f:
        json.dump({"thermal_plants": []}, f)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    staging_output_token = staging_input_token.copy()
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    import os
    
    # Read input JSON file
    with open("death_resources_json", "r") as f:
        data = json.load(f)
    
    # Extract text content (assuming top-level "text" field or similar)
    # Adjust extraction logic based on actual schema if known
    text_content = data.get("text", "") if isinstance(data, dict) else ""
    
    # Write output text file
    with open("death_txt_files", "w") as f:
        f.write(text_content)
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import json
    import csv
    import os
    
    # Read input JSON file
    with open('nuclear_plants_json', 'r') as f:
        data = json.load(f)
    
    # Write output CSV file
    with open('nuclear_csv', 'w', newline='') as f:
        if isinstance(data, list) and len(data) > 0:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
        elif isinstance(data, dict):
            writer = csv.DictWriter(f, fieldnames=data.keys())
            writer.writeheader()
            writer.writerow(data)
        else:
            # Handle empty or unsupported input gracefully
            pass
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import csv
    
    with open('thermal_plants_json', 'r') as f:
        data = json.load(f)
    
    with open('thermal_plants_csv', 'w', newline='') as f:
        if isinstance(data, list) and data:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
        elif isinstance(data, dict):
            writer = csv.DictWriter(f, fieldnames=data.keys())
            writer.writeheader()
            writer.writerow(data)
    return python_task

@op
def end_global(upstream_0):
    # No-op task: consume input without side effects
    completion_token = inputs.get("completion_token")
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    # Read SQL file from filesystem
    with open("dags/create_death_table_sql", "r") as f:
        sql_query = f.read()
    
    # Execute SQL query against PostgreSQL connection
    # (Assuming execution context provides a way to run SQL on conn_postgres)
    # This is a placeholder for the actual execution mechanism
    pass
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import pandas as pd
    
    # Load input CSV file
    df = pd.read_csv("nuclear_csv")
    
    # Ensure deterministic output by sorting if needed (no actual transformation specified)
    df = df.sort_index()
    
    # Save cleaned output CSV file
    df.to_csv("nuclear_clean_datas_csv", index=False)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "success", "message": "Ingestion pipeline completed."}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    import os
    import json
    from pathlib import Path
    
    # Input: death_txt_files (file path from filesystem)
    input_file_path = os.environ.get("death_txt_files")
    if not input_file_path or not Path(input_file_path).is_file():
        raise FileNotFoundError(f"Input file not found: {input_file_path}")
    
    # Read input file content
    with open(input_file_path, "r", encoding="utf-8") as f:
        file_content = f.read()
    
    # Output keys for Redis
    death_raw_redis_key = "death_raw_data"
    imported_death_files_redis_key = "imported_death_files"
    
    # Store outputs as environment variables or write to well-known paths
    # (Assuming downstream tasks read these from env or shared location)
    os.environ["death_raw_redis_key"] = death_raw_redis_key
    os.environ["imported_death_files_redis_key"] = imported_death_files_redis_key
    
    # Write content to a temporary output file if needed for orchestration
    # (Optional, depending on how outputs are consumed)
    output_dir = Path("/tmp/outputs")
    output_dir.mkdir(exist_ok=True)
    (output_dir / "death_raw_data.txt").write_text(file_content, encoding="utf-8")
    (output_dir / "imported_death_files.txt").write_text(input_file_path, encoding="utf-8")
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    
    # Load input CSV file
    thermal_plants_csv = pd.read_csv("thermal_plants_csv")
    
    # Perform minimal deterministic cleaning (e.g., drop completely empty rows/columns)
    thermal_plants_clean = thermal_plants_csv.dropna(how="all").dropna(axis=1, how="all")
    
    # Save cleaned data to output CSV file
    thermal_plants_clean.to_csv("thermal_plants_clean_csv", index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import csv
    import json
    import os
    from typing import Any, Dict, List
    
    # Simulate reading raw death data from Redis (as a dict)
    death_raw_redis_key: Dict[str, Any] = json.loads(os.environ.get("death_raw_redis_key", "{}"))
    
    # Simulate reading city geo-location data from CSV
    city_geo_loc_csv_path: str = os.environ.get("city_geo_loc_csv", "")
    city_geo_map: Dict[str, Dict[str, str]] = {}
    if city_geo_loc_csv_path and os.path.exists(city_geo_loc_csv_path):
        with open(city_geo_loc_csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_key = row.get("city", "").lower()
                city_geo_map[city_key] = row
    
    # Cleanse death records
    cleaned_records: List[Dict[str, Any]] = []
    for record in death_raw_redis_key.get("records", []):
        city = record.get("city", "").lower()
        geo_info = city_geo_map.get(city, {})
        cleansed = {
            "id": record.get("id"),
            "name": record.get("name", "").strip(),
            "city": city,
            "lat": geo_info.get("lat"),
            "lon": geo_info.get("lon"),
            "date_of_death": record.get("date_of_death"),
        }
        if cleansed["name"] and cleansed["date_of_death"]:
            cleaned_records.append(cleansed)
    
    # Generate SQL INSERT statements
    sql_statements: List[str] = []
    for rec in cleaned_records:
        values = ", ".join(
            "NULL" if v is None else f"'{str(v).replace(\"'\", \"''\")}'"
            for v in [rec["id"], rec["name"], rec["city"], rec["lat"], rec["lon"], rec["date_of_death"]]
        )
        sql_statements.append(f"INSERT INTO death_clean VALUES ({values});")
    
    # Write output SQL file
    death_insert_sql_path: str = os.environ.get("death_insert_sql", "")
    if death_insert_sql_path:
        with open(death_insert_sql_path, mode="w", encoding="utf-8") as f:
            f.write("\n".join(sql_statements))
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    sql_file_path = "/dags/create_power_plant_table_sql"
    with open(sql_file_path, "r") as f:
        sql_statement = f.read().strip()
    result = sql_statement
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    import json
    import os
    
    # Read input file path from environment or predefined path based on contract
    input_path = os.environ.get("death_insert_sql", "/dags/death_insert.sql")
    
    # Initialize output token
    death_check_token = {"is_empty": True}
    
    # Check if file exists and is non-empty
    if os.path.isfile(input_path):
        if os.path.getsize(input_path) > 0:
            death_check_token["is_empty"] = False
    
    # Output result as JSON object (side-effect: write to stdout or designated output path if needed)
    print(json.dumps(death_check_token))
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import csv
    import os
    
    # Input file paths (assumed to be available in a known base directory, e.g., from Airflow context or environment)
    THERMAL_PLANTS_CSV = "thermal_plants_clean_csv"
    NUCLEAR_PLANTS_CSV = "nuclear_clean_datas_csv"
    OUTPUT_SQL_FILE = "plant_insert_sql"
    
    # Deterministic SQL output generation
    def generate_insert_statements(csv_path, plant_type):
        statements = []
        if not os.path.exists(csv_path):
            return statements
        with open(csv_path, mode='r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                columns = ', '.join(row.keys())
                values = ', '.join("'{}'".format(v.replace("'", "''") if isinstance(v, str) else v) for v in row.values())
                statements.append(f"INSERT INTO plants ({columns}, plant_type) VALUES ({values}, '{plant_type}');")
        return statements
    
    thermal_statements = generate_insert_statements(THERMAL_PLANTS_CSV, 'thermal')
    nuclear_statements = generate_insert_statements(NUCLEAR_PLANTS_CSV, 'nuclear')
    
    with open(OUTPUT_SQL_FILE, 'w', encoding='utf-8') as f:
        for stmt in thermal_statements + nuclear_statements:
            f.write(stmt + '\n')
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    # Read SQL file from filesystem
    with open("dags/death_insert_sql", "r") as f:
        sql_query = f.read()
    
    # Execute SQL query against PostgreSQL
    # (Assumes external execution context handles connection via conn_postgres)
    pass
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    # Read SQL file from filesystem
    with open('dags/plant_insert_sql', 'r') as f:
        sql_query = f.read()
    
    # Execute SQL query against PostgreSQL connection
    # (Assuming a context-managed DB connection is available via 'conn_postgres')
    cursor = conn_postgres.cursor()
    cursor.execute(sql_query)
    conn_postgres.commit()
    cursor.close()
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    import os
    import json
    import redis
    from pathlib import Path
    
    # Assume connections are injected or available via environment/context
    # For filesystem: use base_path from conn_filesystem -> 'dags'
    DAGS_DIR = Path("dags")
    
    # For Redis: assume default localhost connection (as no details provided)
    redis_client = redis.Redis(decode_responses=True)
    
    # Input: death_raw_redis_key (str key in Redis)
    death_raw_redis_key = task_inputs["death_raw_redis_key"]
    
    # Input: death_insert_sql (file path relative to DAGs dir)
    death_insert_sql_path = DAGS_DIR / task_inputs["death_insert_sql"]
    
    # Output placeholder
    cleaned_death_state = {"status": "success", "details": {}}
    
    # 1. Delete the SQL file if it exists
    if death_insert_sql_path.exists():
        death_insert_sql_path.unlink()
        cleaned_death_state["details"]["sql_file_deleted"] = str(death_insert_sql_path)
    
    # 2. Delete the Redis key if it exists
    if redis_client.exists(death_raw_redis_key):
        redis_client.delete(death_raw_redis_key)
        cleaned_death_state["details"]["redis_key_deleted"] = death_raw_redis_key
    
    # Set output
    task_outputs["cleaned_death_state"] = cleaned_death_state
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    staging_end_token = {"status": "success", "message": "Staging pipeline completed"}
    return python_task

@job
def global_dag():
    start_global_result = start_global()
    ingestion_pipeline_result = ingestion_pipeline(start_global_result)
    ingestion_pipeline_get_city_code_geo_result = ingestion_pipeline_get_city_code_geo(ingestion_pipeline_result)
    ingestion_pipeline_get_death_resource_list_result = ingestion_pipeline_get_death_resource_list(ingestion_pipeline_result)
    ingestion_pipeline_get_nuclear_json_result = ingestion_pipeline_get_nuclear_json(ingestion_pipeline_result)
    ingestion_pipeline_get_thermal_json_result = ingestion_pipeline_get_thermal_json(ingestion_pipeline_result)
    staging_pipeline_result = staging_pipeline(ingestion_pipeline_result)
    ingestion_pipeline_get_death_resources_result = ingestion_pipeline_get_death_resources(ingestion_pipeline_get_death_resource_list_result)
    ingestion_pipeline_get_nuclear_data_result = ingestion_pipeline_get_nuclear_data(ingestion_pipeline_get_nuclear_json_result)
    ingestion_pipeline_get_thermal_data_result = ingestion_pipeline_get_thermal_data(ingestion_pipeline_get_thermal_json_result)
    end_global_result = end_global(staging_pipeline_result)
    staging_pipeline_create_death_table_result = staging_pipeline_create_death_table(staging_pipeline_result)
    staging_pipeline_import_nuclear_clean_data_result = staging_pipeline_import_nuclear_clean_data(staging_pipeline_result)
    ingestion_pipeline_end_result = ingestion_pipeline_end(ingestion_pipeline_get_city_code_geo_result, ingestion_pipeline_get_death_resources_result, ingestion_pipeline_get_nuclear_data_result, ingestion_pipeline_get_thermal_data_result)
    staging_pipeline_load_data_from_ingestion_result = staging_pipeline_load_data_from_ingestion(staging_pipeline_create_death_table_result)
    staging_pipeline_import_thermal_clean_data_result = staging_pipeline_import_thermal_clean_data(staging_pipeline_result, staging_pipeline_import_nuclear_clean_data_result)
    staging_pipeline_cleanse_death_data_result = staging_pipeline_cleanse_death_data(staging_pipeline_load_data_from_ingestion_result)
    staging_pipeline_create_power_plants_table_result = staging_pipeline_create_power_plants_table(staging_pipeline_result, staging_pipeline_import_thermal_clean_data_result)
    staging_pipeline_death_emptiness_check_result = staging_pipeline_death_emptiness_check(staging_pipeline_cleanse_death_data_result)
    staging_pipeline_create_plant_persist_sql_query_result = staging_pipeline_create_plant_persist_sql_query(staging_pipeline_create_power_plants_table_result)
    staging_pipeline_store_deaths_in_postgres_result = staging_pipeline_store_deaths_in_postgres(staging_pipeline_death_emptiness_check_result)
    staging_pipeline_store_plants_in_postgres_result = staging_pipeline_store_plants_in_postgres(staging_pipeline_create_plant_persist_sql_query_result)
    staging_pipeline_clean_tmp_death_files_result = staging_pipeline_clean_tmp_death_files(staging_pipeline_store_deaths_in_postgres_result)
    staging_pipeline_staging_end_result = staging_pipeline_staging_end(staging_pipeline_death_emptiness_check_result, staging_pipeline_store_plants_in_postgres_result, staging_pipeline_clean_tmp_death_files_result)