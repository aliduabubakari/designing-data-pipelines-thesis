from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    from pathlib import Path
    
    # Define input and output directories based on task configuration
    input_dir = Path("input_csv")
    output_dir = Path("output_table_json")
    
    # Ensure the output directory exists
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Process each CSV file matching the pattern
    for csv_file in input_dir.glob("*.csv"):
        # Load CSV content
        with csv_file.open(mode='r', encoding='utf-8', newline='') as f:
            reader = csv.DictReader(f)
            rows = list(reader)
    
        # Reshape data into intermediate table-data representation
        table_data = {
            "metadata": {"source_file": csv_file.name},
            "rows": rows
        }
    
        # Write output JSON
        output_file = output_dir / f"table_data_{csv_file.stem}.json"
        with output_file.open(mode='w', encoding='utf-8') as f:
            json.dump(table_data, f, indent=2)

@task
def reconciliation():
    import json
    import glob
    
    input_files = glob.glob("table_data_*.json")
    aggregated_data = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            content = json.load(f)
            if isinstance(content, list):
                aggregated_data.extend(content)
            else:
                aggregated_data.append(content)
    
    for item in aggregated_data:
        if isinstance(item, dict):
            item['reconciled'] = True
    
    with open("reconciliated_data_001.json", 'w') as f:
        json.dump(aggregated_data, f, indent=2)

@task
def openmeteo_extension():
    import json
    import glob
    import os
    
    # Find the input file based on the pattern
    input_files = glob.glob("reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input file matching pattern 'reconciliated_data_*.json' found.")
    
    input_path = input_files[0]
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Enrich data with mock weather properties (deterministic)
    # Assuming data is a list of records or a dictionary
    if isinstance(data, list):
        for record in data:
            if isinstance(record, dict):
                record["weather"] = {"temperature": 20.0, "windspeed": 10.0, "weather_code": 0}
    elif isinstance(data, dict):
        data["weather"] = {"temperature": 20.0, "windspeed": 10.0, "weather_code": 0}
    
    # Construct output filename
    input_filename = os.path.basename(input_path)
    file_suffix = input_filename.replace("reconciliated_data_", "")
    output_path = f"openmeteo_extended_data_{file_suffix}"
    
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

@task
def column_extension():
    import json
    import glob
    from datetime import datetime
    
    input_files = glob.glob("openmeteo_extended_data_*.json")
    records = []
    
    if input_files:
        with open(input_files[0], 'r') as f:
            records = json.load(f)
    
    if isinstance(records, dict):
        records = [records]
    
    for record in records:
        record['extension_processed_at'] = datetime.utcnow().isoformat()
        record['extension_status'] = 'extended'
    
    with open("column_extended_data_1.json", 'w') as f:
        json.dump(records, f, indent=2)

@task
def save():
    import pandas as pd
    import glob
    import os
    
    # Retrieve input files matching the pattern
    input_files = sorted(glob.glob("column_extended_data_*.json"))
    
    # Load and concatenate data
    frames = [pd.read_json(f) for f in input_files]
    
    if frames:
        final_df = pd.concat(frames, ignore_index=True)
        # Persist the processed result as a final CSV output
        final_df.to_csv("final_output.csv", index=False)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()