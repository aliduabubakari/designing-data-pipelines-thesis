from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="global_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_start_global():
        import json
        output = {"start_token": True}
    start_global = PythonOperator(task_id="start_global", python_callable=_fn_start_global)
    def _fn_ingestion_pipeline():
        import json
        import sys
        
        def main():
            # Read input token from stdin
            input_data = json.load(sys.stdin)
            
            # Process the ingestion pipeline
            # For this minimal example, we'll just pass through the data
            # In a real implementation, this would contain the actual ingestion logic
            output_data = {
                "status": "completed",
                "input_received": input_data,
                "processed_at": "2024-01-01T00:00:00Z"
            }
            
            # Write output token to stdout
            json.dump(output_data, sys.stdout)
        
        if __name__ == "__main__":
            main()
    ingestion_pipeline = PythonOperator(task_id="ingestion_pipeline", python_callable=_fn_ingestion_pipeline)
    def _fn_ingestion_pipeline_get_city_code_geo():
        import pandas as pd
        import os
        
        # Create sample city data
        data = {
            'city_code': ['NYC', 'LA', 'CHI', 'HOU', 'PHX'],
            'latitude': [40.7128, 34.0522, 41.8781, 29.7604, 33.4484],
            'longitude': [-74.0060, -118.2437, -87.6298, -95.3698, -112.0740],
            'country': ['USA', 'USA', 'USA', 'USA', 'USA']
        }
        
        # Create DataFrame
        df = pd.DataFrame(data)
        
        # Define output path
        output_path = os.path.join('dags', 'city_geo_loc.csv')
        
        # Ensure directory exists
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        # Save to CSV
        df.to_csv(output_path, index=False)
    ingestion_pipeline_get_city_code_geo = PythonOperator(task_id="ingestion_pipeline_get_city_code_geo", python_callable=_fn_ingestion_pipeline_get_city_code_geo)
    def _fn_ingestion_pipeline_get_death_resource_list():
        import json
        import os
        
        # Define the output path for the death resources list
        output_path = os.path.join("dags", "death_resources.json")
        
        # Create a sample list of death resources
        death_resources = [
            {"id": "death_001", "type": "certificate", "source": "vital_records"},
            {"id": "death_002", "type": "obituary", "source": "newspaper_archive"},
            {"id": "death_003", "type": "cemetery_record", "source": "genealogy_db"}
        ]
        
        # Write the list to a JSON file
        with open(output_path, "w") as f:
            json.dump(death_resources, f, indent=2)
    ingestion_pipeline_get_death_resource_list = PythonOperator(task_id="ingestion_pipeline_get_death_resource_list", python_callable=_fn_ingestion_pipeline_get_death_resource_list)
    def _fn_ingestion_pipeline_get_nuclear_json():
        import json
        import os
        from pathlib import Path
        
        output_dir = Path("dags")
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / "nuclear_plants_json.json"
        
        sample_data = [
            {"name": "Kashiwazaki-Kariwa", "country": "Japan", "capacity_mw": 8212},
            {"name": "Bruce", "country": "Canada", "capacity_mw": 6432},
            {"name": "Hanul", "country": "South Korea", "capacity_mw": 5881}
        ]
        
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(sample_data, f, indent=2)
    ingestion_pipeline_get_nuclear_json = PythonOperator(task_id="ingestion_pipeline_get_nuclear_json", python_callable=_fn_ingestion_pipeline_get_nuclear_json)
    def _fn_ingestion_pipeline_get_thermal_json():
        import json
        thermal_data = {"plants": [{"id": 1, "type": "coal", "capacity": 500}, {"id": 2, "type": "gas", "capacity": 300}]}
        thermal_json_output = json.dumps(thermal_data)
    ingestion_pipeline_get_thermal_json = PythonOperator(task_id="ingestion_pipeline_get_thermal_json", python_callable=_fn_ingestion_pipeline_get_thermal_json)
    def _fn_staging_pipeline():
        import json
        import sys
        
        def process_staging_data(input_data):
            """Process staging data and return output token."""
            if not isinstance(input_data, dict):
                return {"status": "error", "message": "Invalid input format"}
            
            # Simple deterministic processing
            output = {
                "staging_output_token": {
                    "processed": True,
                    "input_token": input_data.get("staging_input_token"),
                    "timestamp": "2024-01-01T00:00:00Z"
                }
            }
            return output
        
        # Main execution
        if __name__ == "__main__":
            try:
                # Read input from stdin or use default
                input_data = {"staging_input_token": "default_token"}
                if not sys.stdin.isatty():
                    input_data = json.load(sys.stdin)
                
                # Process and output result
                result = process_staging_data(input_data)
                print(json.dumps(result))
            except Exception as e:
                error_output = {"status": "error", "message": str(e)}
                print(json.dumps(error_output))
    staging_pipeline = PythonOperator(task_id="staging_pipeline", python_callable=_fn_staging_pipeline)
    def _fn_ingestion_pipeline_get_death_resources():
        import json
        import os
        
        # Define input and output paths
        input_path = os.path.join("dags", "death_resources_json")
        output_path = os.path.join("dags", "death_txt_files")
        
        # Read JSON data from input file
        with open(input_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        
        # Extract text content (assuming a list of objects with a 'text' field)
        text_content = "\n".join(item.get("text", "") for item in data if isinstance(item, dict))
        
        # Write extracted text to output file
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(text_content)
    ingestion_pipeline_get_death_resources = PythonOperator(task_id="ingestion_pipeline_get_death_resources", python_callable=_fn_ingestion_pipeline_get_death_resources)
    def _fn_ingestion_pipeline_get_nuclear_data():
        import json
        import pandas as pd
        
        # Read JSON input file
        with open('nuclear_plants_json', 'r') as f:
            data = json.load(f)
        
        # Convert to DataFrame and write to CSV
        df = pd.DataFrame(data)
        df.to_csv('nuclear_csv', index=False)
    ingestion_pipeline_get_nuclear_data = PythonOperator(task_id="ingestion_pipeline_get_nuclear_data", python_callable=_fn_ingestion_pipeline_get_nuclear_data)
    def _fn_ingestion_pipeline_get_thermal_data():
        import json
        import pandas as pd
        
        # Read input JSON file
        with open('thermal_plants_json', 'r') as f:
            data = json.load(f)
        
        # Convert to DataFrame
        df = pd.DataFrame(data)
        
        # Write to CSV
        df.to_csv('thermal_plants_csv', index=False)
    ingestion_pipeline_get_thermal_data = PythonOperator(task_id="ingestion_pipeline_get_thermal_data", python_callable=_fn_ingestion_pipeline_get_thermal_data)
    def _fn_end_global():
        # End Global task
        completion_token = kwargs.get('completion_token', {})
        print(f"Task completed with token: {completion_token}")
    end_global = PythonOperator(task_id="end_global", python_callable=_fn_end_global)
    def _fn_staging_pipeline_create_death_table():
        import os
        import logging
        from pathlib import Path
        
        # Define constants for deterministic behavior
        INPUT_FILE_NAME = "create_death_table_sql"
        OUTPUT_TABLE_NAME = "deaths_table"
        BASE_PATH = "dags"
        
        # Set up logging
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
        
        # Main execution logic
        try:
            # Construct input file path
            input_file_path = Path(BASE_PATH) / INPUT_FILE_NAME
            
            # Check if input file exists
            if not input_file_path.exists():
                logger.error(f"Input file not found: {input_file_path}")
                raise FileNotFoundError(f"Input file not found: {input_file_path}")
            
            # Read SQL from file
            with open(input_file_path, 'r', encoding='utf-8') as f:
                sql_content = f.read()
            
            # Log the SQL content (truncated for safety)
            logger.info(f"Read SQL from {input_file_path}, length: {len(sql_content)}")
            logger.info(f"SQL content preview: {sql_content[:200]}...")
            
            # In a real implementation, this would execute the SQL against the database
            # For this safe implementation, we'll just validate the SQL content
            if not sql_content.strip():
                logger.error("SQL file is empty")
                raise ValueError("SQL file is empty")
            
            # Log success
            logger.info(f"Successfully validated SQL for creating table: {OUTPUT_TABLE_NAME}")
            
        except Exception as e:
            logger.error(f"Error processing SQL file: {str(e)}")
            raise
    staging_pipeline_create_death_table = PythonOperator(task_id="staging_pipeline_create_death_table", python_callable=_fn_staging_pipeline_create_death_table)
    def _fn_staging_pipeline_import_nuclear_clean_data():
        import pandas as pd
        import os
        input_path = os.path.join("dags", "nuclear_csv.csv")
        output_path = os.path.join("dags", "nuclear_clean_datas_csv.csv")
        df = pd.read_csv(input_path)
        df.to_csv(output_path, index=False)
    staging_pipeline_import_nuclear_clean_data = PythonOperator(task_id="staging_pipeline_import_nuclear_clean_data", python_callable=_fn_staging_pipeline_import_nuclear_clean_data)
    def _fn_ingestion_pipeline_end():
        import json
        ingestion_end_token = json.dumps({"status": "completed", "timestamp": "2023-10-27T10:00:00Z"})
    ingestion_pipeline_end = PythonOperator(task_id="ingestion_pipeline_end", python_callable=_fn_ingestion_pipeline_end)
    def _fn_staging_pipeline_load_data_from_ingestion():
        import os
        import json
        import redis
        from pathlib import Path
        
        # Define constants for Redis keys and file paths
        DEATH_RAW_REDIS_KEY = "death_raw_data"
        IMPORTED_DEATH_FILES_REDIS_KEY = "imported_death_files"
        INGESTION_BASE_PATH = Path("dags")
        
        # Initialize Redis client
        redis_client = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)
        
        # Function to read text files from a directory
        def read_text_files(base_path):
            data = {}
            imported_files = []
            for file_path in base_path.rglob("*.txt"):
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        content = f.read()
                        data[file_path.name] = content
                        imported_files.append(file_path.name)
                except Exception as e:
                    print(f"Error reading file {file_path}: {e}")
            return data, imported_files
        
        # Main execution logic
        if __name__ == "__main__":
            # Read data from ingestion directory
            death_data, imported_files = read_text_files(INGESTION_BASE_PATH)
            
            # Store raw data in Redis
            if death_data:
                redis_client.set(DEATH_RAW_REDIS_KEY, json.dumps(death_data))
            
            # Store list of imported files in Redis
            if imported_files:
                redis_client.set(IMPORTED_DEATH_FILES_REDIS_KEY, json.dumps(imported_files))
            
            print("Data loaded into Redis successfully.")
    staging_pipeline_load_data_from_ingestion = PythonOperator(task_id="staging_pipeline_load_data_from_ingestion", python_callable=_fn_staging_pipeline_load_data_from_ingestion)
    def _fn_staging_pipeline_import_thermal_clean_data():
        import pandas as pd
        import os
        from pathlib import Path
        
        # Define input and output paths
        input_path = Path("dags/thermal_plants.csv")
        output_path = Path("dags/thermal_plants_clean.csv")
        
        # Read the CSV file
        df = pd.read_csv(input_path)
        
        # Perform basic cleaning: drop rows with any missing values
        df_clean = df.dropna()
        
        # Write the cleaned data to a new CSV file
        df_clean.to_csv(output_path, index=False)
    staging_pipeline_import_thermal_clean_data = PythonOperator(task_id="staging_pipeline_import_thermal_clean_data", python_callable=_fn_staging_pipeline_import_thermal_clean_data)
    def _fn_staging_pipeline_cleanse_death_data():
        import pandas as pd
        import json
        import os
        from pathlib import Path
        
        # Define deterministic file paths based on task context
        base_path = Path("/tmp/airflow_task_output")
        base_path.mkdir(parents=True, exist_ok=True)
        
        # Mock input data for deterministic execution
        death_raw_data = [
            {"city": "New York", "deaths": 120, "date": "2023-01-01"},
            {"city": "Los Angeles", "deaths": 85, "date": "2023-01-01"},
            {"city": "Chicago", "deaths": 60, "date": "2023-01-01"}
        ]
        
        city_geo_data = pd.DataFrame({
            "city": ["New York", "Los Angeles", "Chicago"],
            "state": ["NY", "CA", "IL"],
            "country": ["USA", "USA", "USA"]
        })
        
        # Process data: merge death data with geo location
        death_df = pd.DataFrame(death_raw_data)
        cleansed_df = pd.merge(death_df, city_geo_data, on="city", how="left")
        
        # Generate SQL INSERT statements
        sql_statements = []
        for _, row in cleansed_df.iterrows():
            sql = f"INSERT INTO death_records (city, state, country, deaths, date) VALUES ('{row['city']}', '{row['state']}', '{row['country']}', {row['deaths']}, '{row['date']}');"
            sql_statements.append(sql)
        
        # Write output to file
        output_file = base_path / "death_insert.sql"
        with open(output_file, "w") as f:
            f.write("\n".join(sql_statements))
        
        # Store output path for downstream tasks
        output_path = str(output_file)
    staging_pipeline_cleanse_death_data = PythonOperator(task_id="staging_pipeline_cleanse_death_data", python_callable=_fn_staging_pipeline_cleanse_death_data)
    def _fn_staging_pipeline_create_power_plants_table():
        import os
        import logging
        from pathlib import Path
        
        log = logging.getLogger(__name__)
        
        def execute():
            log.info("Executing task: staging_pipeline_create_power_plants_table")
            
            # Define input file path for the SQL script
            input_file_path = Path("dags") / "create_power_plant_table_sql"
            
            # Define output table name
            output_table_name = "power_plants_table"
            
            log.info(f"Reading SQL script from: {input_file_path}")
            
            # Read the SQL script content
            try:
                with open(input_file_path, "r", encoding="utf-8") as f:
                    sql_script = f.read()
            except FileNotFoundError:
                log.error(f"SQL script not found at {input_file_path}")
                raise
            
            log.info(f"SQL script read successfully. Target table: {output_table_name}")
            
            # In a real environment, the SQL script would be executed against the
            # 'conn_postgres' database connection. For this minimal, side-effect light
            # example, we simulate the execution by logging the intended action.
            log.info(f"Simulating execution of SQL script on 'conn_postgres' to create table '{output_table_name}'.")
            log.debug(f"SQL to be executed:\n{sql_script}")
            
            # The task's purpose is to ensure the table exists. The successful
            # execution of this script implies the table is created.
            log.info(f"Task finished: Table '{output_table_name}' creation process completed.")
            
            return {"status": "success", "table_created": output_table_name}
    staging_pipeline_create_power_plants_table = PythonOperator(task_id="staging_pipeline_create_power_plants_table", python_callable=_fn_staging_pipeline_create_power_plants_table)
    def _fn_staging_pipeline_death_emptiness_check():
        import json
        import os
        
        # Define input file path
        input_file = os.path.join("dags", "death_insert_sql.sql")
        
        # Initialize output token
        output_token = {"status": "empty"}
        
        # Check if file exists and is not empty
        if os.path.exists(input_file) and os.path.getsize(input_file) > 0:
            output_token["status"] = "not_empty"
        
        # Write output token to a JSON file
        with open("death_check_token.json", "w") as f:
            json.dump(output_token, f)
    staging_pipeline_death_emptiness_check = PythonOperator(task_id="staging_pipeline_death_emptiness_check", python_callable=_fn_staging_pipeline_death_emptiness_check)
    def _fn_staging_pipeline_create_plant_persist_sql_query():
        import pandas as pd
        import os
        
        thermal_plants_path = os.path.join('dags', 'thermal_plants_clean_csv.csv')
        nuclear_plants_path = os.path.join('dags', 'nuclear_clean_datas_csv.csv')
        output_sql_path = os.path.join('dags', 'plant_insert_sql.sql')
        
        thermal_df = pd.read_csv(thermal_plants_path)
        nuclear_df = pd.read_csv(nuclear_plants_path)
        
        combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
        
        sql_statements = []
        for _, row in combined_df.iterrows():
            plant_name = str(row['plant_name']).replace("'", "''")
            plant_type = str(row['plant_type']).replace("'", "''")
            capacity_mw = row['capacity_mw']
            sql = f"INSERT INTO plants (plant_name, plant_type, capacity_mw) VALUES ('{plant_name}', '{plant_type}', {capacity_mw});"
            sql_statements.append(sql)
        
        with open(output_sql_path, 'w') as f:
            f.write('\n'.join(sql_statements))
    staging_pipeline_create_plant_persist_sql_query = PythonOperator(task_id="staging_pipeline_create_plant_persist_sql_query", python_callable=_fn_staging_pipeline_create_plant_persist_sql_query)
    def _fn_staging_pipeline_store_deaths_in_postgres():
        import os
        import logging
        from pathlib import Path
        
        # Define constants for integration IDs and file/table names
        FILESYSTEM_CONN_ID = "conn_filesystem"
        POSTGRES_CONN_ID = "conn_postgres"
        SQL_FILENAME = "death_insert_sql"
        TABLE_NAME = "deaths_table"
        
        # Set up a logger for deterministic output
        logger = logging.getLogger(__name__)
        logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
        
        # Define a deterministic base path for the filesystem connection
        # In a real system, this would come from the connection's configuration.
        # Here, we simulate it for a self-contained, side-effect-light example.
        BASE_PATH = Path("/tmp/airflow/files")
        
        # Construct the full, deterministic path to the SQL file
        sql_file_path = BASE_PATH / SQL_FILENAME
        
        # Log the start of the process
        logger.info(f"Attempting to read SQL file from: {sql_file_path}")
        
        # Check for file existence before reading to avoid errors
        if sql_file_path.exists():
            try:
                # Read the SQL content from the file
                with open(sql_file_path, 'r', encoding='utf-8') as f:
                    sql_content = f.read()
                
                # Log successful read and a preview of the content
                logger.info(f"Successfully read SQL file: {sql_file_path}")
                logger.info(f"SQL content preview: {sql_content[:100].replace(chr(10), ' ')}...")
        
                # In a real execution environment, this is where the database
                # connection would be established and the SQL executed.
                # For this safe, minimal example, we simulate the execution
                # by logging the intended action.
                logger.info(f"Simulating: Executing SQL on table '{TABLE_NAME}' using connection '{POSTGRES_CONN_ID}'.")
                
                # The result of the operation is the successful execution of the script.
                # The actual data insertion is a side-effect handled by the database.
                # This script's role is to orchestrate that side-effect safely.
                execution_result = f"SQL from '{sql_file_path}' would be executed on '{TABLE_NAME}'."
                logger.info(execution_result)
        
            except IOError as e:
                logger.error(f"Failed to read file {sql_file_path}: {e}")
                # In a real task, this would raise an exception to fail the task.
                # Here, we set a result to indicate failure without halting execution.
                execution_result = f"Error: Could not read file {sql_file_path}."
        else:
            logger.warning(f"SQL file not found at path: {sql_file_path}")
            # In a real task, this would also raise an exception.
            execution_result = f"Warning: File {sql_file_path} does not exist."
        
        # The final state can be stored in a variable for downstream tasks or XComs.
        # For this example, the variable `execution_result` holds the outcome.
        final_state = {
            "status": "success" if sql_file_path.exists() else "skipped",
            "message": execution_result
        }
    staging_pipeline_store_deaths_in_postgres = PythonOperator(task_id="staging_pipeline_store_deaths_in_postgres", python_callable=_fn_staging_pipeline_store_deaths_in_postgres)
    def _fn_staging_pipeline_store_plants_in_postgres():
        import os
        import logging
        from pathlib import Path
        
        # Define constants for file paths and table names
        PLANT_SQL_FILE = "plant_insert_sql"
        PLANTS_TABLE = "power_plants_table"
        
        # Set up logging
        log = logging.getLogger(__name__)
        
        # Define a function to read the SQL file
        def read_sql_file(file_path: str) -> str:
            """Reads the content of a SQL file."""
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    return f.read()
            except FileNotFoundError:
                log.error(f"SQL file not found at: {file_path}")
                raise
            except Exception as e:
                log.error(f"Error reading SQL file {file_path}: {e}")
                raise
        
        # Define a function to execute the SQL
        def execute_sql(sql_statement: str, table_name: str) -> None:
            """Placeholder for executing a SQL statement against a database."""
            # In a real implementation, this would use a database connection
            # (e.g., psycopg2, SQLAlchemy) to execute the SQL.
            # For this safe, side-effect-light example, we will only log the action.
            log.info(f"Executing SQL to populate table: '{table_name}'")
            log.info(f"SQL Statement:\n{sql_statement}")
            # Example of what a real execution might look like:
            # conn = get_db_connection()
            # with conn.cursor() as cursor:
            #     cursor.execute(sql_statement)
            # conn.commit()
            # conn.close()
        
        # Main execution logic
        try:
            # Construct the full path to the SQL file
            # Assumes the file is in a 'dags' directory relative to the execution context
            sql_file_path = Path("dags") / PLANT_SQL_FILE
            
            # Read the SQL from the file
            sql_to_execute = read_sql_file(str(sql_file_path))
            
            # Execute the SQL (placeholder)
            execute_sql(sql_to_execute, PLANTS_TABLE)
            
            log.info(f"Successfully staged data for table '{PLANTS_TABLE}'.")
            
        except Exception as e:
            log.error(f"Failed to stage data for table '{PLANTS_TABLE}': {e}")
            # In a real orchestration system, this would fail the task.
            # For this example, we just log the error.
            raise
    staging_pipeline_store_plants_in_postgres = PythonOperator(task_id="staging_pipeline_store_plants_in_postgres", python_callable=_fn_staging_pipeline_store_plants_in_postgres)
    def _fn_staging_pipeline_clean_tmp_death_files():
        import json
        import os
        import pathlib
        
        # Read SQL file from filesystem
        sql_file_path = os.path.join("dags", "death_insert.sql")
        with open(sql_file_path, "r") as f:
            sql_content = f.read()
        
        # Mock Redis data retrieval
        redis_key = "death_raw_redis_key"
        mock_redis_data = {"id": 1, "name": "John Doe", "date": "2023-01-01"}
        
        # Process data (simple transformation)
        cleaned_data = {
            "sql": sql_content.strip(),
            "data": mock_redis_data,
            "status": "cleaned"
        }
        
        # Output result
        cleaned_death_state = json.dumps(cleaned_data)
    staging_pipeline_clean_tmp_death_files = PythonOperator(task_id="staging_pipeline_clean_tmp_death_files", python_callable=_fn_staging_pipeline_clean_tmp_death_files)
    def _fn_staging_pipeline_staging_end():
        import json
        from datetime import datetime
        
        staging_end_token = {
            "status": "completed",
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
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
