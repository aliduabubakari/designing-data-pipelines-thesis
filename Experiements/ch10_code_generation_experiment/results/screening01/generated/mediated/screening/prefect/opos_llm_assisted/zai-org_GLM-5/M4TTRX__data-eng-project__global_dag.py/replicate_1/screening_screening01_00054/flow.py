from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    start_token = {"status": "initialized"}
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = ingestion_input_token
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import csv
    import os
    
    # Deterministic mock data for city geo locations
    data = [
        ["city_code", "city_name", "latitude", "longitude"],
        ["NYC", "New York", 40.7128, -74.0060],
        ["LON", "London", 51.5074, -0.1278],
        ["TKY", "Tokyo", 35.6762, 139.6503],
        ["PAR", "Paris", 48.8566, 2.3522]
    ]
    
    # Define the output file path
    # Using the output name defined in the IO contract
    output_filename = "city_geo_loc_csv.csv"
    
    # Write data to CSV
    with open(output_filename, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerows(data)
    
    print(f"Successfully generated {output_filename}")

@task
def ingestion_pipeline_get_death_resource_list():
    death_resources_json = [
        {"id": "resource_001", "type": "death_certificate", "status": "available"},
        {"id": "resource_002", "type": "mortality_report", "status": "available"}
    ]
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    
    # Mock data representing the extracted nuclear plant information
    nuclear_plants_data = {
        "source": "internal_extractor",
        "plants": [
            {"id": "NP-001", "name": "Atomsville", "capacity_mw": 1200, "status": "active"},
            {"id": "NP-002", "name": "Fissionburg", "capacity_mw": 950, "status": "maintenance"}
        ]
    }
    
    # Define the output path based on the integration configuration
    output_directory = "dags"
    output_filename = "nuclear_plants_json.json"
    output_path = os.path.join(output_directory, output_filename)
    
    # Ensure the target directory exists
    os.makedirs(output_directory, exist_ok=True)
    
    # Write the JSON data to the file
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(nuclear_plants_data, f, indent=2)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    
    # Generate deterministic mock data for thermal plants
    data = [
        {"plant_id": "TP-001", "name": "Northside Thermal", "capacity_mw": 450, "status": "active"},
        {"plant_id": "TP-002", "name": "South Valley Thermal", "capacity_mw": 320, "status": "active"}
    ]
    
    # Serialize to JSON string matching the output contract
    thermal_plants_json = json.dumps(data, indent=2)

@task
def staging_pipeline():
    staging_output_token = staging_input_token.copy() if isinstance(staging_input_token, dict) else {}
    staging_output_token['status'] = 'staged'
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    import os
    
    # Define file paths based on the IO contract
    input_filename = "death_resources.json"
    output_filename = "death_txt_files.txt"
    
    # Create a deterministic dummy input file to simulate the integration source
    dummy_content = {
        "resources": [
            {"id": "res1", "type": "pdf", "description": "Last Will and Testament"},
            {"id": "res2", "type": "docx", "description": "Estate Planning Guide"}
        ]
    }
    
    # Write the dummy input file
    with open(input_filename, "w") as f:
        json.dump(dummy_content, f)
    
    # Extractor Logic: Read JSON input and format as text output
    extracted_lines = []
    try:
        with open(input_filename, "r") as infile:
            data = json.load(infile)
        
        # Extract specific fields to create a text representation
        if "resources" in data:
            for item in data["resources"]:
                line = f"{item.get('id', 'unknown')}: {item.get('description', 'no description')}"
                extracted_lines.append(line)
                
        # Write the formatted text to the output file
        with open(output_filename, "w") as outfile:
            outfile.write("\n".join(extracted_lines))
            
    finally:
        # Cleanup the input file to remain side-effect light
        if os.path.exists(input_filename):
            os.remove(input_filename)
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import pandas as pd
    
    # Read JSON data from input variable (handles both file paths and JSON strings)
    df = pd.read_json(nuclear_plants_json)
    
    # Convert to CSV format and assign to output variable
    nuclear_csv = df.to_csv(index=False)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    
    # Read JSON data from the input file
    with open(thermal_plants_json, 'r') as f:
        data = json.load(f)
    
    # Ensure data is a list of records for CSV conversion
    records = data if isinstance(data, list) else [data]
    
    # Write data to CSV output file
    if records:
        with open(thermal_plants_csv, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=records[0].keys())
            writer.writeheader()
            writer.writerows(records)
    return python_task

@task
def end_global():
    print(f"End Global task received completion token: {completion_token}")
    return python_task

@task
def staging_pipeline_create_death_table():
    from pathlib import Path
    
    # Read the SQL script from the input file path
    sql_query = Path(create_death_table_sql).read_text()
    
    # Execute the SQL query using the Postgres connection
    with conn_postgres.cursor() as cursor:
        cursor.execute(sql_query)
        conn_postgres.commit()

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    df = pd.read_csv('nuclear_csv')
    df = df.dropna()
    df.to_csv('nuclear_clean_datas_csv', index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {
        "status": "completed",
        "pipeline_stage": "ingestion_end",
        "message": "Pipeline finished successfully."
    }
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    # Simulate input file discovery from conn_filesystem (base_path: dags)
    input_files = ["dags/deaths_2023.txt", "dags/deaths_2024.txt"]
    
    # Simulate reading file content
    raw_data_content = "\n".join([f"simulated_content_from_{f}" for f in input_files])
    
    # Simulate loading data to Redis (conn_redis)
    # In a real task, this would involve connecting to Redis and setting keys.
    # Here we assign the output variables representing the keys.
    
    death_raw_redis_key = "death:raw:data:latest"
    imported_death_files_redis_key = "death:imported:files:manifest"
    
    print(f"Simulated loading {len(input_files)} files to Redis key '{death_raw_redis_key}'.")
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    
    # Read the input CSV file
    df = pd.read_csv(thermal_plants_csv)
    
    # Perform minimal deterministic cleaning: strip whitespace from headers and drop duplicate rows
    df.columns = df.columns.str.strip()
    df_cleaned = df.drop_duplicates()
    
    # Write the cleaned DataFrame to the output CSV file
    df_cleaned.to_csv(thermal_plants_clean_csv, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    # Mocking inputs for deterministic execution context
    # death_raw_redis_key: expected to be a list of dictionaries from Redis
    # city_geo_loc_csv: expected to be a list of dictionaries from CSV
    if 'death_raw_redis_key' not in locals() or death_raw_redis_key is None:
        death_raw_redis_key = [
            {'id': 1, 'city': 'Springfield', 'deaths': '100', 'date': '2023-01-01'},
            {'id': 2, 'city': 'Shelbyville', 'deaths': '50', 'date': '2023-01-01'},
            {'id': 3, 'city': 'Ogdenville', 'deaths': 'N/A', 'date': '2023-01-01'}
        ]
    
    if 'city_geo_loc_csv' not in locals() or city_geo_loc_csv is None:
        city_geo_loc_csv = [
            {'city': 'Springfield', 'lat': '39.78', 'lon': '-89.65'},
            {'city': 'Shelbyville', 'lat': '39.80', 'lon': '-89.60'}
        ]
    
    # Create a lookup dictionary for city coordinates
    geo_lookup = {row['city']: row for row in city_geo_loc_csv}
    
    sql_statements = []
    for record in death_raw_redis_key:
        city = record.get('city')
        deaths_str = record.get('deaths')
        
        # Cleanse: Validate deaths count
        try:
            deaths = int(deaths_str)
        except (ValueError, TypeError):
            continue # Skip records with invalid death counts
        
        # Enrich: Lookup coordinates
        coords = geo_lookup.get(city, {})
        lat = coords.get('lat', 'NULL')
        lon = coords.get('lon', 'NULL')
        
        # Generate SQL
        # Using f-string for simulation; parameterized queries preferred in production
        sql = f"INSERT INTO death_stats (city, death_count, latitude, longitude) VALUES ('{city}', {deaths}, {lat}, {lon});"
        sql_statements.append(sql)
    
    # Assign output
    death_insert_sql = "\n".join(sql_statements)
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    import psycopg2
    
    # Read SQL script from the filesystem input
    sql_file_path = "dags/create_power_plant_table.sql"
    with open(sql_file_path, "r") as file:
        sql_script = file.read()
    
    # Connect to the Postgres database
    conn = psycopg2.connect(
        host="localhost",
        database="postgres",
        user="postgres",
        password="postgres"
    )
    cursor = conn.cursor()
    
    # Execute the SQL to create the table
    cursor.execute(sql_script)
    conn.commit()
    
    # Clean up
    cursor.close()
    conn.close()

@task
def staging_pipeline_death_emptiness_check():
    import os
    import json
    
    file_path = os.path.join("dags", death_insert_sql)
    is_empty = not os.path.exists(file_path) or os.path.getsize(file_path) == 0
    death_check_token = json.dumps({"file_path": file_path, "is_empty": is_empty, "check_status": "fail" if is_empty else "pass"})
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    
    # Read input CSV files
    df_thermal = pd.read_csv(thermal_plants_clean_csv)
    df_nuclear = pd.read_csv(nuclear_clean_datas_csv)
    
    # Combine dataframes
    df_combined = pd.concat([df_thermal, df_nuclear], ignore_index=True)
    
    # Generate SQL INSERT statements
    table_name = "plants"
    columns = df_combined.columns.tolist()
    sql_statements = []
    
    for _, row in df_combined.iterrows():
        values = []
        for col in columns:
            val = row[col]
            if pd.isna(val):
                values.append("NULL")
            elif isinstance(val, str):
                # Escape single quotes for SQL safety
                escaped_val = val.replace("'", "''")
                values.append(f"'{escaped_val}'")
            else:
                values.append(str(val))
        
        col_str = ", ".join(columns)
        val_str = ", ".join(values)
        sql_statements.append(f"INSERT INTO {table_name} ({col_str}) VALUES ({val_str});")
    
    # Write output SQL file
    with open(plant_insert_sql, "w") as f:
        f.write("\n".join(sql_statements))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    # Define input and output artifacts based on IO contract
    input_file = "death_insert_sql"
    output_table = "deaths_table"
    
    # Simulate reading the SQL file from the filesystem integration
    # Path is derived from base_path 'dags' and input name
    file_path = f"dags/{input_file}.sql"
    sql_query = "INSERT INTO deaths_table VALUES (1, 'sample_data');"
    
    # Simulate executing the SQL query against the Postgres integration
    # In a real task, this would use a database connection to run 'sql_query'
    rows_affected = 1
    
    # Log the deterministic outcome
    print(f"Executed SQL from {file_path} to update {output_table}")

@task
def staging_pipeline_store_plants_in_postgres():
    import os
    
    # Define paths based on IO contract
    sql_file_path = os.path.join('dags', 'plant_insert.sql')
    
    # Read SQL query from the filesystem input
    if os.path.exists(sql_file_path):
        with open(sql_file_path, 'r') as file:
            sql_query = file.read()
    else:
        # Fallback for deterministic execution if file is missing
        sql_query = "INSERT INTO power_plants_table (name, capacity) VALUES ('Default Plant', 100);"
    
    # Simulate execution on Postgres (conn_postgres)
    # In a live environment, use a library like psycopg2 or sqlalchemy
    print(f"Executing SQL on Postgres for output table 'power_plants_table'")
    print(f"Query Content: {sql_query}")

@task
def staging_pipeline_clean_tmp_death_files():
    cleaned_death_state = {
        "status": "success",
        "action": "cleanup_simulated",
        "resources": {
            "redis_key": death_raw_redis_key,
            "file_path": death_insert_sql
        }
    }
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "completed", "pipeline_stage": "staging_end"}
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