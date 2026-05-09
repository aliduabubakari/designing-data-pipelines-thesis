from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    import json
    start_token = {"status": "started", "message": "Global start initiated"}
    return python_task

@task
def ingestion_pipeline():
    ingestion_input_token = __inputs__["ingestion_input_token"]
    ingestion_output_token = {"status": "received", "payload": ingestion_input_token}
    __outputs__["ingestion_output_token"] = ingestion_output_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import os
    
    output_path = os.path.join("dags", "city_geo_loc_csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    city_geo_data = [
        {"city_code": "NYC", "latitude": 40.7128, "longitude": -74.0060},
        {"city_code": "LON", "latitude": 51.5074, "longitude": -0.1278},
        {"city_code": "TOK", "latitude": 35.6762, "longitude": 139.6503}
    ]
    
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["city_code", "latitude", "longitude"])
        writer.writeheader()
        writer.writerows(city_geo_data)

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    
    output_path = os.path.join("dags", "death_resources.json")
    resources = [
        {"id": "death_001", "type": "death_certificate", "source": "vital_records"},
        {"id": "death_002", "type": "obituary", "source": "newspaper_archive"},
        {"id": "death_003", "type": "funeral_home_record", "source": "funeral_home_db"}
    ]
    with open(output_path, "w") as f:
        json.dump(resources, f, indent=2)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants.json")
    data = {"plants": []}
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    
    output_path = os.path.join("dags", "thermal_plants.json")
    data = {"plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def staging_pipeline():
    staging_input_token = __context__.get_input("staging_input_token")
    staging_output_token = {"status": "received", "data": staging_input_token}
    __context__.set_output("staging_output_token", staging_output_token)
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    import os
    
    input_path = os.path.join("dags", "death_resources_json.json")
    output_dir = os.path.join("dags", "death_txt_files")
    
    with open(input_path, "r") as f:
        resources = json.load(f)
    
    os.makedirs(output_dir, exist_ok=True)
    
    for i, resource in enumerate(resources):
        file_path = os.path.join(output_dir, f"resource_{i}.txt")
        with open(file_path, "w") as f:
            f.write(str(resource))
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    from pathlib import Path
    
    input_path = Path("dags") / "nuclear_plants_json"
    output_path = Path("dags") / "nuclear_csv"
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    with open(output_path, "w", newline="") as f:
        if data:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    import os
    
    input_path = "dags/thermal_plants_json"
    output_path = "dags/thermal_plants_csv"
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w', newline='') as f:
        if data:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@task
def end_global():
    completion_token = inputs["completion_token"]
    result = {"status": "completed", "token": completion_token}
    return python_task

@task
def staging_pipeline_create_death_table():
    import json
    import os
    from pathlib import Path
    
    # Read SQL file from filesystem integration
    sql_path = Path("dags") / "create_death_table_sql.sql"
    with open(sql_path, "r") as f:
        sql_statement = f.read()
    
    # Execute SQL against PostgreSQL (simulated)
    # In production, this would use a database connection
    execution_result = {"status": "success", "rows_affected": 0, "sql": sql_statement}
    
    # Write output metadata
    output_metadata = {
        "table_name": "deaths_table",
        "integration": "conn_postgres",
        "sql_executed": sql_statement,
        "result": execution_result
    }
    
    with open("/tmp/deaths_table_metadata.json", "w") as f:
        json.dump(output_metadata, f)

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    import os
    
    input_path = os.path.join("dags", "nuclear_csv")
    output_path = os.path.join("dags", "nuclear_clean_datas_csv")
    
    df = pd.read_csv(input_path)
    df_clean = df.dropna()
    df_clean.to_csv(output_path, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "completed", "pipeline": "ingestion", "timestamp": "2024-01-01T00:00:00Z"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import json
    import os
    from pathlib import Path
    
    # Read input file
    input_path = Path("/dags/death_txt_files")
    with open(input_path, "r") as f:
        death_data = f.read()
    
    # Store raw data in Redis
    import redis
    r = redis.Redis(host="localhost", port=6379, db=0)
    r.set("death_raw_redis_key", death_data)
    
    # Track imported files
    imported_files = json.dumps([str(input_path)])
    r.set("imported_death_files_redis_key", imported_files)
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    import os
    
    input_path = "dags/thermal_plants.csv"
    output_path = "dags/thermal_plants_clean.csv"
    
    df = pd.read_csv(input_path)
    df = df.drop_duplicates().dropna(how='all')
    df.to_csv(output_path, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import json
    import csv
    import os
    from datetime import datetime
    
    # Read death data from Redis (simulated as local JSON file)
    death_raw_path = "/tmp/death_raw_redis_key.json"
    with open(death_raw_path, "r") as f:
        death_records = json.load(f)
    
    # Read city geo-location CSV
    city_geo_path = "/tmp/city_geo_loc_csv.csv"
    city_geo = {}
    with open(city_geo_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_geo[row["city"].strip().lower()] = row
    
    # Cleanse death records
    cleansed = []
    for rec in death_records:
        # Normalize city name
        city = rec.get("city", "").strip().lower()
        geo = city_geo.get(city, {})
        
        # Validate date
        try:
            death_date = datetime.strptime(rec["death_date"], "%Y-%m-%d")
        except (ValueError, KeyError):
            continue
        
        # Build cleansed record
        cleansed.append({
            "person_id": rec.get("person_id"),
            "death_date": death_date.strftime("%Y-%m-%d"),
            "city": city.title(),
            "state": geo.get("state", ""),
            "country": geo.get("country", ""),
            "latitude": geo.get("latitude", ""),
            "longitude": geo.get("longitude", ""),
            "cause": rec.get("cause", "").strip(),
            "source": rec.get("source", ""),
            "processed_at": datetime.utcnow().isoformat()
        })
    
    # Generate SQL INSERT statements
    sql_lines = []
    for rec in cleansed:
        cols = ", ".join(rec.keys())
        vals = ", ".join(f"'{v}'" if isinstance(v, str) else str(v) for v in rec.values())
        sql_lines.append(f"INSERT INTO death_records ({cols}) VALUES ({vals});")
    
    # Write SQL output file
    output_path = "/tmp/death_insert_sql.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_lines))
    
    print(f"Cleansed {len(cleansed)} records, wrote SQL to {output_path}")
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    import json
    import os
    from pathlib import Path
    
    # Read SQL file from filesystem integration
    sql_path = Path("dags") / "create_power_plant_table_sql.sql"
    with open(sql_path, "r") as f:
        sql_statement = f.read()
    
    # Execute SQL against Postgres (simplified - actual connection would use psycopg2 or similar)
    # This is a placeholder for the actual database execution
    execution_result = {"status": "executed", "sql": sql_statement, "target_table": "power_plants_table"}
    
    # Write execution metadata
    output_path = Path("/tmp/power_plants_table_metadata.json")
    with open(output_path, "w") as f:
        json.dump(execution_result, f)

@task
def staging_pipeline_death_emptiness_check():
    import json
    import os
    
    input_path = os.path.join("dags", "death_insert_sql.sql")
    with open(input_path, "r") as f:
        sql_content = f.read().strip()
    
    is_empty = len(sql_content) == 0
    death_check_token = {"empty": is_empty, "sql_length": len(sql_content)}
    
    output_path = "death_check_token.json"
    with open(output_path, "w") as f:
        json.dump(death_check_token, f)
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import csv
    import os
    
    input_dir = os.path.join(os.getcwd(), 'dags')
    thermal_file = os.path.join(input_dir, 'thermal_plants_clean_csv.csv')
    nuclear_file = os.path.join(input_dir, 'nuclear_clean_datas_csv.csv')
    output_file = os.path.join(input_dir, 'plant_insert_sql.sql')
    
    sql_statements = []
    for csv_file in [thermal_file, nuclear_file]:
        with open(csv_file, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                columns = ', '.join(row.keys())
                values = ', '.join(f"'{v}'" if v else 'NULL' for v in row.values())
                sql_statements.append(f"INSERT INTO plants ({columns}) VALUES ({values});")
    
    with open(output_file, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    import json
    import os
    from pathlib import Path
    
    # Read SQL file from filesystem integration
    sql_path = Path("dags") / "death_insert_sql.sql"
    sql_statement = sql_path.read_text()
    
    # Simulate PostgreSQL execution (no actual connection)
    # In production, this would use psycopg2 or SQLAlchemy
    execution_result = {
        "status": "success",
        "rows_affected": 0,
        "table": "deaths_table",
        "sql": sql_statement[:100] + "..."
    }
    
    # Write result as JSON for downstream tasks
    output_path = Path("/tmp/staging_pipeline_store_deaths_in_postgres_result.json")
    output_path.write_text(json.dumps(execution_result))

@task
def staging_pipeline_store_plants_in_postgres():
    import json
    import os
    from pathlib import Path
    
    # Read SQL from file
    sql_path = Path("dags") / "plant_insert_sql.sql"
    sql_content = sql_path.read_text()
    
    # Execute SQL against PostgreSQL
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "postgres"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres")
    )
    cur = conn.cursor()
    cur.execute(sql_content)
    conn.commit()
    cur.close()
    conn.close()

@task
def staging_pipeline_clean_tmp_death_files():
    import json
    import os
    import tempfile
    import shutil
    
    # Read death raw data from Redis
    death_raw = json.loads(__import__('redis').Redis.from_url('redis://localhost:6379/0').get('death_raw_redis_key'))
    
    # Read SQL file from filesystem
    sql_path = os.path.join('dags', 'death_insert_sql.sql')
    with open(sql_path, 'r') as f:
        sql_content = f.read()
    
    # Clean temp files
    tmp_dir = tempfile.gettempdir()
    for f in os.listdir(tmp_dir):
        if f.startswith('death_') and f.endswith('.tmp'):
            os.remove(os.path.join(tmp_dir, f))
    
    # Prepare cleaned state
    cleaned_death_state = {
        'status': 'cleaned',
        'records_processed': len(death_raw),
        'sql_template': sql_content
    }
    
    # Output cleaned state as JSON
    print(json.dumps(cleaned_death_state))
    return python_task

@task
def staging_pipeline_staging_end():
    import json
    staging_end_token = {"status": "completed", "stage": "staging"}
    print(json.dumps(staging_end_token))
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