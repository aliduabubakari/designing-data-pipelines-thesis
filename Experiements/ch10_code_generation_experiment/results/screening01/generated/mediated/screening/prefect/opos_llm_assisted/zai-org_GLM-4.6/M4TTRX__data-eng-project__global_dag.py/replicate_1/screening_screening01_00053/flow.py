from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    import json
    start_token = {"status": "started", "timestamp": "2023-01-01T00:00:00Z"}
    return python_task

@task
def ingestion_pipeline():
    import json
    import uuid
    
    def process_data(input_data):
        if not isinstance(input_data, dict):
            raise ValueError("Input must be a dictionary")
        
        processed = {
            "id": str(uuid.uuid4()),
            "original_data": input_data,
            "status": "processed"
        }
        return processed
    
    # Simulate processing
    ingestion_input_token = {"source": "example", "records": [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]}
    ingestion_output_token = process_data(ingestion_input_token)
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import pandas as pd
    import os
    
    # Define output path
    output_dir = "dags"
    output_filename = "city_geo_loc.csv"
    output_path = os.path.join(output_dir, output_filename)
    
    # Create directory if it doesn't exist
    os.makedirs(output_dir, exist_ok=True)
    
    # Create sample data
    data = {
        "city_code": ["NYC", "LA", "CHI", "HOU", "PHX"],
        "latitude": [40.7128, 34.0522, 41.8781, 29.7604, 33.4484],
        "longitude": [-74.0060, -118.2437, -87.6298, -95.3698, -112.0740]
    }
    
    # Create DataFrame and save to CSV
    df = pd.DataFrame(data)
    df.to_csv(output_path, index=False)

@task
def ingestion_pipeline_get_death_resource_list():
    import json
    import os
    from pathlib import Path
    
    # Define the output file path relative to the DAGs directory
    output_dir = Path("dags")
    output_file = output_dir / "death_resources.json"
    
    # Create a deterministic list of sample death resources
    death_resources = [
        {"id": "dr_001", "name": "Death Certificate Template", "type": "template"},
        {"id": "dr_002", "name": "Mortuary Service List", "type": "service"},
        {"id": "dr_003", "name": "Cemetery Locations", "type": "location"},
    ]
    
    # Ensure the output directory exists
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Write the list to a JSON file
    with open(output_file, "w") as f:
        json.dump(death_resources, f, indent=2)
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    import json
    import os
    from pathlib import Path
    
    output_dir = Path("dags")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_plants.json"
    
    sample_data = {
        "plants": [
            {"name": "Plant A", "capacity_mw": 1000, "status": "operational"},
            {"name": "Plant B", "capacity_mw": 1200, "status": "operational"},
            {"name": "Plant C", "capacity_mw": 800, "status": "maintenance"}
        ]
    }
    
    with open(output_path, "w") as f:
        json.dump(sample_data, f, indent=2)

@task
def ingestion_pipeline_get_thermal_json():
    import json
    import os
    from pathlib import Path
    
    output_path = Path("dags/thermal_plants_json.json")
    output_data = {"status": "success", "source": "thermal_plants"}
    os.makedirs(output_path.parent, exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(output_data, f)

@task
def staging_pipeline():
    import json
    import sys
    
    def process_staging_data(input_data):
        """Process staging input data and return output token."""
        if not isinstance(input_data, dict):
            raise ValueError("Input must be a dictionary")
        
        # Simple deterministic processing
        processed = {
            "status": "staged",
            "input_token": input_data.get("staging_input_token", ""),
            "timestamp": "2024-01-01T00:00:00Z"
        }
        
        return {"staging_output_token": json.dumps(processed)}
    
    # Main execution
    if __name__ == "__main__":
        try:
            # Read input from stdin or use default
            input_data = {"staging_input_token": "default_token"}
            result = process_staging_data(input_data)
            print(json.dumps(result))
        except Exception as e:
            print(json.dumps({"error": str(e)}))
            sys.exit(1)
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    import os
    
    input_path = os.path.join("dags", "death_resources_json")
    output_path = os.path.join("dags", "death_txt_files")
    
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    if isinstance(data, list):
        content = "\n".join(str(item) for item in data)
    else:
        content = str(data)
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(content)
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import pandas as pd
    import pathlib
    
    input_path = pathlib.Path("nuclear_plants_json")
    output_path = pathlib.Path("nuclear_csv")
    
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    df.to_csv(output_path, index=False)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import pandas as pd
    import json
    import os
    
    input_path = "dags/thermal_plants_json"
    output_path = "dags/thermal_plants_csv"
    
    if os.path.exists(input_path):
        with open(input_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        df = pd.DataFrame(data)
        df.to_csv(output_path, index=False, encoding="utf-8")
    else:
        pd.DataFrame().to_csv(output_path, index=False, encoding="utf-8")
    return python_task

@task
def end_global():
    import json
    import sys
    import os
    import logging
    from typing import Any, Dict
    
    # Configure basic logging
    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
    
    # Define a placeholder for the input data
    # In a real Prefect execution context, this would be injected by the orchestrator.
    # For this standalone script, we'll simulate it.
    # The task expects an input named 'completion_token' of kind 'object'.
    # We'll assume it's passed as a JSON string via an environment variable for this simulation.
    simulated_input_json_str = os.environ.get("PREFECT_INPUT_JSON", '{"completion_token": {"status": "success"}}')
    
    try:
        # Parse the simulated input
        input_data: Dict[str, Any] = json.loads(simulated_input_json_str)
        completion_token = input_data.get("completion_token")
    
        if completion_token is None:
            logging.warning("Input 'completion_token' not found in the provided data.")
            # In a real task, this might be a failure condition.
            # Here, we'll log and proceed to a clean exit.
        else:
            # The task is named "End Global", implying a terminal or summary action.
            # The safest action is to log the received token and exit cleanly.
            logging.info(f"End Global task received completion_token: {completion_token}")
    
        # The task has no outputs, so no further action is needed.
        # The script will now terminate, signaling successful completion.
        logging.info("End Global task finished successfully.")
    
    except json.JSONDecodeError as e:
        logging.error(f"Failed to decode input JSON: {e}")
        # Exit with a non-zero status code to indicate failure
        sys.exit(1)
    except Exception as e:
        logging.error(f"An unexpected error occurred in End Global task: {e}")
        # Exit with a non-zero status code to indicate failure
        sys.exit(1)
    return python_task

@task
def staging_pipeline_create_death_table():
    import os
    import pathlib
    import sqlite3
    import tempfile
    from typing import Dict, Any
    
    # Define deterministic file paths using a temporary directory
    temp_dir = tempfile.gettempdir()
    sql_file_path = os.path.join(temp_dir, "create_death_table.sql")
    db_file_path = os.path.join(temp_dir, "staging_pipeline.db")
    
    # Create a dummy SQL file for the input
    sql_content = "CREATE TABLE IF NOT EXISTS deaths (id INTEGER PRIMARY KEY, name TEXT, age INTEGER);"
    pathlib.Path(sql_file_path).write_text(sql_content)
    
    # Simulate loading the SQL file content
    sql_to_execute = pathlib.Path(sql_file_path).read_text()
    
    # Simulate executing the SQL against a database to create the table
    # This uses a local SQLite file to represent the 'conn_postgres' integration
    conn = sqlite3.connect(db_file_path)
    cursor = conn.cursor()
    cursor.execute(sql_to_execute)
    conn.commit()
    conn.close()
    
    # Prepare the output dictionary to represent the created table
    output_data: Dict[str, Any] = {
        "deaths_table": {
            "integration_id": "conn_postgres",
            "kind": "table",
            "location": db_file_path,
            "status": "created"
        }
    }

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas as pd
    import os
    
    input_path = os.path.join("dags", "nuclear_csv.csv")
    output_path = os.path.join("dags", "nuclear_clean_datas_csv.csv")
    
    df = pd.read_csv(input_path)
    df_cleaned = df.dropna()
    df_cleaned.to_csv(output_path, index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "completed", "timestamp": "2023-10-27T10:00:00Z"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import json
    from pathlib import Path
    
    # Define input and output paths/keys based on the task's io_contract
    # These would typically be injected by the orchestration framework.
    # For this standalone script, we define them explicitly.
    input_dir = Path("dags")  # Corresponds to conn_filesystem base_path
    output_key_1 = "death_raw_redis_key"  # Corresponds to first output name
    output_key_2 = "imported_death_files_redis_key"  # Corresponds to second output name
    
    # Simulate loading data from the filesystem input
    # This is a placeholder for actual file reading logic.
    # It creates a deterministic result based on the directory's existence.
    if input_dir.exists() and input_dir.is_dir():
        # In a real scenario, you would list and read files here.
        # For safety and determinism, we create a predictable payload.
        file_list = [f.name for f in input_dir.iterdir() if f.is_file()]
        loaded_data = {"status": "loaded", "files_found": file_list}
    else:
        loaded_data = {"status": "no_data", "message": f"Input directory '{input_dir}' not found."}
    
    # Simulate writing the loaded data to Redis outputs
    # This is a placeholder for actual Redis client logic.
    # The data is prepared to be stored under the specified keys.
    redis_payload_1 = {output_key_1: json.dumps(loaded_data)}
    redis_payload_2 = {output_key_2: json.dumps({"imported_at": "2023-10-27T10:00:00Z", "source": "filesystem"})}
    
    # The final state of the outputs, which the orchestration framework would capture.
    # This script's side-effect is limited to local file system inspection.
    # It does not write any files or make network calls.
    final_outputs = {
        output_key_1: redis_payload_1[output_key_1],
        output_key_2: redis_payload_2[output_key_2]
    }
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    import os
    
    input_path = os.path.join("dags", "thermal_plants.csv")
    output_path = os.path.join("dags", "thermal_plants_clean.csv")
    
    df = pd.read_csv(input_path)
    df_clean = df.dropna()
    df_clean.to_csv(output_path, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    import pandas as pd
    import json
    import io
    
    # Mock input data for deterministic execution
    mock_death_data = [
        {"city": "New York", "deaths": 120, "date": "2023-01-01"},
        {"city": "Los Angeles", "deaths": 85, "date": "2023-01-01"},
        {"city": "Chicago", "deaths": 60, "date": "2023-01-01"}
    ]
    
    mock_city_geo = [
        {"city": "New York", "latitude": 40.7128, "longitude": -74.0060},
        {"city": "Los Angeles", "latitude": 34.0522, "longitude": -118.2437},
        {"city": "Chicago", "latitude": 41.8781, "longitude": -87.6298}
    ]
    
    # Convert mock data to DataFrames
    death_df = pd.DataFrame(mock_death_data)
    city_geo_df = pd.DataFrame(mock_city_geo)
    
    # Merge death data with city geo data
    merged_df = pd.merge(death_df, city_geo_df, on="city", how="left")
    
    # Generate SQL INSERT statements
    sql_statements = []
    for _, row in merged_df.iterrows():
        sql = f"INSERT INTO death_records (city, deaths, date, latitude, longitude) VALUES ('{row['city']}', {row['deaths']}, '{row['date']}', {row['latitude']}, {row['longitude']});"
        sql_statements.append(sql)
    
    # Combine SQL statements
    final_sql = "\n".join(sql_statements)
    
    # Simulate writing to file
    output_buffer = io.StringIO()
    output_buffer.write(final_sql)
    output_content = output_buffer.getvalue()
    
    # Store result for downstream tasks
    task_output = {
        "sql_content": output_content,
        "record_count": len(sql_statements)
    }
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    import os
    import pathlib
    import sys
    
    # Set up deterministic environment
    os.environ["PYTHONPATH"] = str(pathlib.Path(__file__).parent)
    sys.path.insert(0, str(pathlib.Path(__file__).parent))
    
    # Define constants for task execution
    INPUT_FILE_PATH = "dags/create_power_plant_table_sql"
    OUTPUT_TABLE_NAME = "power_plants_table"
    DB_CONNECTION_ID = "conn_postgres"
    
    # Mock execution placeholder
    def execute_sql_task():
        """
        Placeholder for SQL execution logic.
        In a real implementation, this would:
        1. Read SQL from INPUT_FILE_PATH
        2. Execute against DB_CONNECTION_ID
        3. Create OUTPUT_TABLE_NAME
        """
        return f"Table {OUTPUT_TABLE_NAME} created successfully"
    
    # Execute task
    result = execute_sql_task()
    print(result)

@task
def staging_pipeline_death_emptiness_check():
    import json
    import os
    
    # Define input file path
    input_path = os.path.join("dags", "death_insert_sql")
    
    # Check if file exists and is not empty
    file_exists = os.path.exists(input_path)
    is_not_empty = False
    if file_exists:
        is_not_empty = os.path.getsize(input_path) > 0
    
    # Prepare output token
    output_token = {"file_exists": file_exists, "is_not_empty": is_not_empty}
    
    # Serialize output to JSON string
    output_json = json.dumps(output_token)
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    import os
    
    thermal_plants_path = os.path.join("dags", "thermal_plants_clean_csv.csv")
    nuclear_plants_path = os.path.join("dags", "nuclear_clean_datas_csv.csv")
    output_sql_path = os.path.join("dags", "plant_insert_sql.sql")
    
    thermal_df = pd.read_csv(thermal_plants_path)
    nuclear_df = pd.read_csv(nuclear_plants_path)
    
    thermal_df['plant_type'] = 'thermal'
    nuclear_df['plant_type'] = 'nuclear'
    
    combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
    
    sql_statements = []
    for index, row in combined_df.iterrows():
        plant_id = row.get('id', '')
        name = row.get('name', '').replace("'", "''")
        capacity = row.get('capacity_mw', 0)
        plant_type = row.get('plant_type', '')
        fuel_type = row.get('fuel_type', '').replace("'", "''")
        location = row.get('location', '').replace("'", "''")
        
        sql = f"INSERT INTO plants (id, name, capacity_mw, plant_type, fuel_type, location) VALUES ('{plant_id}', '{name}', {capacity}, '{plant_type}', '{fuel_type}', '{location}');"
        sql_statements.append(sql)
    
    with open(output_sql_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    import os
    import pandas as pd
    from sqlalchemy import create_engine
    
    # Read SQL file from filesystem
    sql_file_path = os.path.join("dags", "death_insert_sql.sql")
    with open(sql_file_path, "r") as f:
        sql_query = f.read()
    
    # Create database connection (using environment variables for safety)
    db_url = os.getenv("POSTGRES_URL")
    if not db_url:
        raise ValueError("POSTGRES_URL environment variable not set")
    
    engine = create_engine(db_url)
    
    # Execute SQL query
    with engine.connect() as conn:
        conn.execute(sql_query)
        conn.commit()

@task
def staging_pipeline_store_plants_in_postgres():
    import os
    import pandas as pd
    from sqlalchemy import create_engine
    
    # Define deterministic file paths
    sql_file_path = os.path.join("dags", "plant_insert_sql.sql")
    db_connection_string = "postgresql://user:password@localhost:5432/dbname"
    
    # Read SQL from file
    with open(sql_file_path, "r") as f:
        sql_statement = f.read()
    
    # Create database engine
    engine = create_engine(db_connection_string)
    
    # Execute SQL statement
    with engine.connect() as conn:
        conn.execute(sql_statement)

@task
def staging_pipeline_clean_tmp_death_files():
    import json
    import os
    import pathlib
    
    # Define constants
    REDIS_KEY = "death_raw_redis_key"
    SQL_FILE_PATH = "death_insert.sql"
    OUTPUT_STATE = {"status": "cleaned", "files_processed": 0}
    
    # Simulate reading from Redis (placeholder for actual Redis connection)
    # In a real scenario, this would fetch data using the Redis key.
    redis_data = {"temp_files": ["tmp_death_1.csv", "tmp_death_2.csv"]}
    
    # Simulate reading SQL file (placeholder for actual filesystem access)
    # In a real scenario, this would read the SQL file from the filesystem.
    sql_content = "INSERT INTO death_records VALUES (...);"
    
    # Process files: clean up temporary files
    for temp_file in redis_data.get("temp_files", []):
        # Simulate file removal
        file_path = pathlib.Path(temp_file)
        if file_path.exists():
            file_path.unlink()
            OUTPUT_STATE["files_processed"] += 1
    
    # Prepare output
    cleaned_death_state = json.dumps(OUTPUT_STATE)
    return python_task

@task
def staging_pipeline_staging_end():
    import json
    from datetime import datetime
    
    staging_end_token = {
        "status": "completed",
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }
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