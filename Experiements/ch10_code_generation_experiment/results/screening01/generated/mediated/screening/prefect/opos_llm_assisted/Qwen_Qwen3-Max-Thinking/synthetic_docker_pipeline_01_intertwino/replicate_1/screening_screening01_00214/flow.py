from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    from pathlib import Path
    
    input_path = next(Path(".").glob("*.csv"))
    output_path = Path("table_data_output.json")
    
    with open(input_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=2)

@task
def reconciliation():
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("table_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input file matching 'table_data_*.json' found.")
    
    with open(input_files[0], "r") as f:
        data = json.load(f)
    
    # Minimal deterministic placeholder for reconciliation logic
    reconciled_data = data
    
    output_path = "reconciliated_data_output.json"
    with open(output_path, "w") as f:
        json.dump(reconciled_data, f, indent=2)

@task
def openmeteo_extension():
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
    
    # Placeholder for weather enrichment logic (no external calls, deterministic)
    # Assuming data is a list of records with 'date' and 'location' fields
    if isinstance(data, list) and len(data) > 0:
        for record in data:
            # Add deterministic mock weather properties
            record["temperature_c"] = 20.0
            record["weather_condition"] = "sunny"
    
    # Write output
    output_path = "openmeteo_extended_data_output.json"
    with open(output_path, "w") as f:
        json.dump(data, f)

@task
def column_extension():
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
        record.setdefault('extended_column_1', 'default_value')
        record.setdefault('extended_column_2', 0)
    
    # Write output
    output_path = "column_extended_data_output.json"
    with open(output_path, 'w') as f:
        json.dump(records, f)

@task
def save():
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
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    if isinstance(data, list) and len(data) > 0:
        fieldnames = data[0].keys()
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
    else:
        # Handle empty or non-list data gracefully
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            pass  # create empty file

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()