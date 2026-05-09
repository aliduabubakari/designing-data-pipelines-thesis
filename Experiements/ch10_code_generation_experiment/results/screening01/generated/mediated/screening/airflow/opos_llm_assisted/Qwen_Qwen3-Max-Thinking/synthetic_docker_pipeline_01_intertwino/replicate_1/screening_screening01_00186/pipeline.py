from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import os
        from pathlib import Path
        
        input_dir = Path("/inputs")
        output_dir = Path("/outputs")
        
        # Find the first CSV file matching the pattern
        input_files = list(input_dir.glob("*.csv"))
        if not input_files:
            raise FileNotFoundError("No CSV file found in input directory matching pattern '*.csv'")
        input_csv = input_files[0]
        
        # Read CSV and convert to list of dictionaries
        with open(input_csv, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            table_data = list(reader)
        
        # Write as JSON to output file
        output_file = output_dir / f"table_data_{input_csv.stem}.json"
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(table_data, f, ensure_ascii=False, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        import os
        
        input_files = glob.glob("table_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input files matching 'table_data_*.json' found.")
        
        latest_input = max(input_files, key=os.path.getmtime)
        with open(latest_input, 'r') as f:
            data = json.load(f)
        
        reconciled_data = data
        
        output_path = "reconciliated_data_output.json"
        with open(output_path, 'w') as f:
            json.dump(reconciled_data, f, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import os
        import glob
        
        # Find input file
        input_files = glob.glob("reconciliated_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input file matching 'reconciliated_data_*.json' found.")
        input_path = input_files[0]
        
        # Load input data
        with open(input_path, "r") as f:
            data = json.load(f)
        
        # Placeholder for weather enrichment logic (no external calls)
        # Assuming data is a list of records with 'date' and 'location' fields
        # In a real scenario, this would call OpenMeteo API, but we keep it side-effect free
        enriched_data = []
        for record in data:
            # Simulate deterministic weather enrichment
            enriched_record = record.copy()
            enriched_record["weather"] = {
                "temperature": 20.0,
                "precipitation": 0.0,
                "wind_speed": 5.0
            }
            enriched_data.append(enriched_record)
        
        # Write output
        output_path = "openmeteo_extended_data_output.json"
        with open(output_path, "w") as f:
            json.dump(enriched_data, f)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import os
        import glob
        
        input_files = glob.glob("openmeteo_extended_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input files matching 'openmeteo_extended_data_*.json' found.")
        
        # Process the first matching file (deterministic selection)
        input_path = sorted(input_files)[0]
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Ensure data is a list of records
        records = data if isinstance(data, list) else [data]
        
        # Extend each record with additional columns (example: static placeholder values)
        for record in records:
            record.setdefault('extended_column_1', 'default_value_1')
            record.setdefault('extended_column_2', 'default_value_2')
        
        # Write output
        output_path = "column_extended_data_output.json"
        with open(output_path, 'w') as f:
            json.dump(records, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json
        import csv
        import glob
        import os
        
        input_files = glob.glob("column_extended_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input JSON files found matching pattern 'column_extended_data_*.json'")
        
        # Deterministically select the first file (alphabetically sorted)
        input_path = sorted(input_files)[0]
        output_path = "final_output.csv"
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list) and len(data) > 0:
            fieldnames = data[0].keys()
            with open(output_path, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
        else:
            # Handle empty or non-list data gracefully
            with open(output_path, 'w') as f:
                pass  # create empty file
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
