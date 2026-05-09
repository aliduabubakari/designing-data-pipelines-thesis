from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    start_token = {"status": "started", "timestamp": "2024-01-01T00:00:00"}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    import json
    import sys
    
    # Read input token from stdin
    input_data = json.loads(sys.stdin.read())
    ingestion_input_token = input_data.get("ingestion_input_token", {})
    
    # Process: simply pass through the token (placeholder for actual ingestion logic)
    ingestion_output_token = ingestion_input_token
    
    # Write output token to stdout
    output = {"ingestion_output_token": ingestion_output_token}
    sys.stdout.write(json.dumps(output))
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import csv
    import os
    
    output_path = os.path.join('dags', 'city_geo_loc_csv.csv')
    city_data = [
        ['city_code', 'latitude', 'longitude'],
        ['NYC', '40.7128', '-74.0060'],
        ['LON', '51.5074', '-0.1278'],
        ['TOK', '35.6762', '139.6503']
    ]
    
    with open(output_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(city_data)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "death_resources.json")
    resources = [
        {"id": "death_001", "type": "death_certificate", "source": "vital_records"},
        {"id": "death_002", "type": "obituary", "source": "newspaper_archive"},
        {"id": "death_003", "type": "funeral_home_record", "source": "funeral_homes"}
    ]
    with open(output_path, "w") as f:
        json.dump(resources, f, indent=2)
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    import os
    
    output_path = os.path.join("dags", "nuclear_plants.json")
    data = {"plants": []}
    with open(output_path, "w") as f:
        json.dump(data, f)
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    import os
    
    # Define output path
    output_dir = "/tmp/thermal_data"
    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, "thermal_plants.json")
    
    # Sample thermal plant data
    thermal_plants = [
        {"name": "Plant A", "capacity_mw": 500, "fuel_type": "coal"},
        {"name": "Plant B", "capacity_mw": 300, "fuel_type": "gas"},
        {"name": "Plant C", "capacity_mw": 200, "fuel_type": "oil"}
    ]
    
    # Write JSON output
    with open(output_path, "w") as f:
        json.dump(thermal_plants, f, indent=2)
    
    print(f"Thermal plants JSON written to {output_path}")
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    staging_input_token = __task_inputs__["staging_input_token"]
    staging_output_token = {"status": "received", "data": staging_input_token}
    __task_outputs__["staging_output_token"] = staging_output_token
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    import os
    
    input_path = os.path.join("dags", "death_resources_json.json")
    output_dir = os.path.join("dags", "death_txt_files")
    os.makedirs(output_dir, exist_ok=True)
    
    with open(input_path, "r") as f:
        resources = json.load(f)
    
    for i, resource in enumerate(resources):
        file_path = os.path.join(output_dir, f"death_resource_{i}.txt")
        with open(file_path, "w") as f:
            f.write(str(resource))
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import json
    import csv
    import os
    
    input_path = os.path.join('dags', 'nuclear_plants_json')
    output_path = os.path.join('dags', 'nuclear_csv')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list) and len(data) > 0:
        fieldnames = list(data[0].keys())
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import csv
    import os
    
    input_path = os.path.join('dags', 'thermal_plants_json')
    output_path = os.path.join('dags', 'thermal_plants_csv')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, dict):
        data = [data]
    
    with open(output_path, 'w', newline='') as f:
        if data:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def end_global(upstream_0):
    completion_token = completion_token  # pass through
    result = {"status": "completed", "completion_token": completion_token}
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    import json
    import os
    
    # Load SQL file from filesystem integration
    sql_path = os.path.join("dags", "create_death_table.sql")
    with open(sql_path, "r") as f:
        sql_statement = f.read()
    
    # Execute SQL against Postgres (simulated)
    # In production, this would use a database connection
    execution_result = {"status": "success", "rows_affected": 0, "table": "deaths_table"}
    
    # Output result as JSON for downstream tasks
    print(json.dumps(execution_result))
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import csv
    import os
    
    input_path = os.path.join('dags', 'nuclear_csv')
    output_path = os.path.join('dags', 'nuclear_clean_datas_csv')
    
    with open(input_path, 'r', newline='') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            cleaned = {k: v.strip() if isinstance(v, str) else v for k, v in row.items()}
            writer.writerow(cleaned)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "completed", "pipeline": "ingestion", "timestamp": "2025-01-01T00:00:00"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    import json
    import os
    import redis
    
    # Connect to Redis
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    # Read death text files from filesystem
    death_files_dir = '/path/to/death_txt_files'
    death_data = []
    imported_files = []
    
    for filename in os.listdir(death_files_dir):
        if filename.endswith('.txt'):
            filepath = os.path.join(death_files_dir, filename)
            with open(filepath, 'r') as f:
                content = f.read()
            death_data.append(content)
            imported_files.append(filename)
    
    # Store in Redis
    r.set('death_raw_redis_key', json.dumps(death_data))
    r.set('imported_death_files_redis_key', json.dumps(imported_files))
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import csv
    import os
    
    input_path = "dags/thermal_plants_csv.csv"
    output_path = "dags/thermal_plants_clean_csv.csv"
    
    with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            cleaned = {k: v.strip() if v else v for k, v in row.items()}
            writer.writerow(cleaned)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import json
    import csv
    import os
    from datetime import datetime
    
    # Read death data from Redis (simulated as local JSON file)
    death_raw_path = "/tmp/death_raw.json"
    with open(death_raw_path, "r") as f:
        death_records = json.load(f)
    
    # Read city geo-location CSV
    city_geo_path = "/tmp/city_geo.csv"
    city_lookup = {}
    with open(city_geo_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_lookup[row["city"].strip().lower()] = row
    
    # Cleanse death records
    cleansed = []
    for rec in death_records:
        city = rec.get("city", "").strip().lower()
        geo = city_lookup.get(city, {})
        cleansed.append({
            "death_id": rec.get("death_id"),
            "person_id": rec.get("person_id"),
            "death_date": rec.get("death_date"),
            "city": rec.get("city"),
            "state": geo.get("state", ""),
            "country": geo.get("country", ""),
            "latitude": geo.get("latitude", ""),
            "longitude": geo.get("longitude", ""),
            "cleansed_at": datetime.utcnow().isoformat()
        })
    
    # Generate SQL INSERT statements
    sql_lines = []
    for rec in cleansed:
        cols = ", ".join(rec.keys())
        vals = ", ".join(f"'{v}'" if v else "NULL" for v in rec.values())
        sql_lines.append(f"INSERT INTO death_cleansed ({cols}) VALUES ({vals});")
    
    sql_output = "\n".join(sql_lines)
    
    # Write SQL output file
    output_path = "/tmp/death_insert.sql"
    with open(output_path, "w") as f:
        f.write(sql_output)
    
    print(f"Cleansed {len(cleansed)} records. SQL written to {output_path}")
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    import json
    import os
    
    # Read SQL file from filesystem integration
    sql_path = os.path.join('dags', 'create_power_plant_table_sql.sql')
    with open(sql_path, 'r') as f:
        sql_statement = f.read()
    
    # Execute SQL against PostgreSQL
    import psycopg2
    conn = psycopg2.connect(
        host=os.environ.get('POSTGRES_HOST', 'localhost'),
        database=os.environ.get('POSTGRES_DB', 'postgres'),
        user=os.environ.get('POSTGRES_USER', 'postgres'),
        password=os.environ.get('POSTGRES_PASSWORD', '')
    )
    cursor = conn.cursor()
    cursor.execute(sql_statement)
    conn.commit()
    cursor.close()
    conn.close()
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    import json
    import os
    
    input_path = os.path.join('dags', 'death_insert_sql.sql')
    with open(input_path, 'r') as f:
        content = f.read().strip()
    
    is_empty = len(content) == 0
    result = {'death_check_token': 'empty' if is_empty else 'non_empty'}
    print(json.dumps(result))
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import csv
    import os
    
    input_dir = os.path.join('dags', 'data')
    output_dir = os.path.join('dags', 'data')
    
    thermal_file = os.path.join(input_dir, 'thermal_plants_clean_csv.csv')
    nuclear_file = os.path.join(input_dir, 'nuclear_clean_datas_csv.csv')
    output_file = os.path.join(output_dir, 'plant_insert_sql.sql')
    
    sql_statements = []
    
    for csv_file in [thermal_file, nuclear_file]:
        with open(csv_file, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                columns = ', '.join(row.keys())
                values = ', '.join(f"'{v}'" if v else 'NULL' for v in row.values())
                sql = f"INSERT INTO plants ({columns}) VALUES ({values});"
                sql_statements.append(sql)
    
    with open(output_file, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    import json
    import os
    import subprocess
    import tempfile
    
    # Read SQL from file input
    sql_path = "/dags/death_insert.sql"
    with open(sql_path, 'r') as f:
        sql = f.read()
    
    # Write SQL to temp file for psql
    with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as tmp:
        tmp.write(sql)
        tmp_path = tmp.name
    
    # Execute via psql (PostgreSQL client)
    env = os.environ.copy()
    env['PGHOST'] = 'localhost'
    env['PGPORT'] = '5432'
    env['PGDATABASE'] = 'postgres'
    env['PGUSER'] = 'postgres'
    env['PGPASSWORD'] = 'postgres'
    
    result = subprocess.run(
        ['psql', '-f', tmp_path],
        env=env,
        capture_output=True,
        text=True,
        timeout=300
    )
    
    os.unlink(tmp_path)
    
    if result.returncode != 0:
        raise RuntimeError(f"SQL execution failed: {result.stderr}")
    
    print(f"Deaths stored successfully. Output: {result.stdout[:200]}")
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    import json
    import os
    import subprocess
    import tempfile
    
    # Read SQL from file input
    sql_path = "/dags/plant_insert_sql.sql"
    with open(sql_path, "r") as f:
        sql = f.read()
    
    # Write SQL to temp file for psql
    with tempfile.NamedTemporaryFile(mode="w", suffix=".sql", delete=False) as tmp:
        tmp.write(sql)
        tmp_path = tmp.name
    
    # Execute via psql (no password, local socket)
    result = subprocess.run(
        ["psql", "-h", "/var/run/postgresql", "-d", "postgres", "-f", tmp_path],
        capture_output=True,
        text=True,
        timeout=30
    )
    os.unlink(tmp_path)
    
    # Check success
    if result.returncode != 0:
        raise RuntimeError(f"SQL execution failed: {result.stderr}")
    
    # Output metadata
    print(json.dumps({"rows_affected": None, "table": "power_plants_table"}))
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    import json
    import os
    import tempfile
    import shutil
    
    # Read death_raw_redis_key from Redis (simulated as local file for safety)
    death_raw_path = "/tmp/death_raw_redis_key.json"
    with open(death_raw_path, "r") as f:
        death_raw = json.load(f)
    
    # Read death_insert_sql from filesystem
    death_sql_path = "/tmp/death_insert_sql.sql"
    with open(death_sql_path, "r") as f:
        death_sql = f.read()
    
    # Clean: remove temp files
    os.remove(death_raw_path)
    os.remove(death_sql_path)
    
    # Output cleaned state
    cleaned_death_state = {"status": "cleaned", "raw_removed": True, "sql_removed": True}
    print(json.dumps(cleaned_death_state))
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    import json
    staging_end_token = {"status": "completed", "stage": "staging"}
    print(json.dumps(staging_end_token))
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