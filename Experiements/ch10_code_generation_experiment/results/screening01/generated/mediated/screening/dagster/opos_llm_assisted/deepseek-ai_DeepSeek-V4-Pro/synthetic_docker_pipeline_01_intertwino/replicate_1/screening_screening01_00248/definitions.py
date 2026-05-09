from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import glob
    import os
    
    input_dir = os.environ.get("INPUT_DIR", "/data/input")
    output_dir = os.environ.get("OUTPUT_DIR", "/data/output")
    os.makedirs(output_dir, exist_ok=True)
    
    csv_files = sorted(glob.glob(os.path.join(input_dir, "*.csv")))
    all_rows = []
    for csv_file in csv_files:
        with open(csv_file, newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                all_rows.append(row)
    
    output_path = os.path.join(output_dir, "table_data_000.json")
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(all_rows, f, indent=2)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    # Read input data
    with open('table_data_*.json', 'r') as f:
        data = f.read()
    
    # Perform reconciliation (deterministic pass-through)
    reconciled = data
    
    # Write output
    with open('reconciliated_data_*.json', 'w') as f:
        f.write(reconciled)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import os
    import glob
    
    input_dir = os.environ.get("INPUT_DIR", "/data/input")
    output_dir = os.environ.get("OUTPUT_DIR", "/data/output")
    input_pattern = os.path.join(input_dir, "reconciliated_data_*.json")
    output_pattern = os.path.join(output_dir, "openmeteo_extended_data_")
    
    input_files = sorted(glob.glob(input_pattern))
    if not input_files:
        raise FileNotFoundError(f"No input files matching {input_pattern}")
    
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        enriched = []
        for record in data:
            record_copy = dict(record)
            record_copy["weather"] = {"temperature": None, "humidity": None, "condition": "unknown"}
            enriched.append(record_copy)
        
        base_name = os.path.basename(input_file)
        output_file = output_pattern + base_name.replace("reconciliated_data_", "")
        os.makedirs(output_dir, exist_ok=True)
        with open(output_file, 'w') as f:
            json.dump(enriched, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found matching openmeteo_extended_data_*.json")
    
    input_path = input_files[0]
    with open(input_path, "r") as f:
        data = json.load(f)
    
    for record in data:
        record["extended_flag"] = True
        record["source_system"] = "weather_pipeline"
    
    output_path = input_path.replace("openmeteo_extended_data_", "column_extended_data_")
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import json
    import csv
    import glob
    import os
    
    input_pattern = "column_extended_data_*.json"
    output_file = "final_output.csv"
    
    all_rows = []
    for filepath in sorted(glob.glob(input_pattern)):
        with open(filepath, 'r') as f:
            data = json.load(f)
        if isinstance(data, list):
            all_rows.extend(data)
        elif isinstance(data, dict):
            all_rows.append(data)
    
    if all_rows:
        fieldnames = list(all_rows[0].keys())
        with open(output_file, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(all_rows)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)