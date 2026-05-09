from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    import glob
    import os
    
    input_dir = os.environ.get("INPUT_DIR", "/data/input")
    output_dir = os.environ.get("OUTPUT_DIR", "/data/output")
    os.makedirs(output_dir, exist_ok=True)
    
    csv_files = sorted(glob.glob(os.path.join(input_dir, "*.csv")))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {input_dir}")
    
    all_rows = []
    for csv_path in csv_files:
        with open(csv_path, newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                all_rows.append(row)
    
    output_path = os.path.join(output_dir, "table_data_1.json")
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(all_rows, f, indent=2)

@task
def reconciliation():
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("table_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found matching table_data_*.json")
    
    merged = []
    for f in input_files:
        with open(f, "r") as fh:
            data = json.load(fh)
        if isinstance(data, list):
            merged.extend(data)
        else:
            merged.append(data)
    
    # deterministic reconciliation: deduplicate by JSON-serialized key, preserving order
    seen = set()
    reconciled = []
    for item in merged:
        key = json.dumps(item, sort_keys=True, default=str)
        if key not in seen:
            seen.add(key)
            reconciled.append(item)
    
    output_file = "reconciliated_data_000.json"
    with open(output_file, "w") as fh:
        json.dump(reconciled, fh, indent=2)

@task
def openmeteo_extension():
    import json
    import os
    import glob
    
    input_dir = os.environ.get("FILESYSTEM_DATA_PATH", "/data")
    output_dir = input_dir
    
    input_files = sorted(glob.glob(os.path.join(input_dir, "reconciliated_data_*.json")))
    if not input_files:
        raise FileNotFoundError("No reconciled input files found")
    
    latest_input = input_files[-1]
    with open(latest_input, "r") as f:
        data = json.load(f)
    
    enriched = {"source": latest_input, "weather": {"status": "pending", "provider": "openmeteo"}, "records": data}
    
    output_name = "openmeteo_extended_data_" + os.path.basename(latest_input).split("_", 2)[-1]
    output_path = os.path.join(output_dir, output_name)
    with open(output_path, "w") as f:
        json.dump(enriched, f, indent=2)

@task
def column_extension():
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found matching openmeteo_extended_data_*.json")
    
    input_path = input_files[0]
    with open(input_path, "r") as f:
        records = json.load(f)
    
    for record in records:
        record["extended_flag"] = True
        record["source_system"] = "column_extension"
    
    output_path = input_path.replace("openmeteo_extended_data_", "column_extended_data_")
    with open(output_path, "w") as f:
        json.dump(records, f, indent=2)

@task
def save():
    import json
    import csv
    import glob
    import os
    
    input_pattern = "column_extended_data_*.json"
    output_file = "final_output.csv"
    
    json_files = sorted(glob.glob(input_pattern))
    if not json_files:
        raise FileNotFoundError(f"No files matching pattern: {input_pattern}")
    
    all_rows = []
    for file_path in json_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
        if isinstance(data, list):
            all_rows.extend(data)
        elif isinstance(data, dict):
            all_rows.append(data)
    
    if not all_rows:
        raise ValueError("No data found in input files")
    
    fieldnames = list(all_rows[0].keys())
    with open(output_file, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_rows)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()