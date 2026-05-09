from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import os
    import glob
    
    input_files = glob.glob("*.csv")
    if not input_files:
        raise FileNotFoundError("No CSV files found matching pattern '*.csv'")
    
    output_data = []
    for input_file in input_files:
        with open(input_file, mode='r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            rows = list(reader)
            output_data.extend(rows)
    
    output_filename = "table_data_output.json"
    with open(output_filename, mode='w', encoding='utf-8') as f:
        json.dump(output_data, f, ensure_ascii=False, indent=2)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import glob
    import os
    
    input_files = glob.glob("table_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input files matching 'table_data_*.json' found.")
    
    # Use the first matching file deterministically
    input_path = sorted(input_files)[0]
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Minimal deterministic reconciliation placeholder
    # (actual reconciliation logic would go here)
    reconciled_data = data
    
    output_path = "reconciliated_data_output.json"
    with open(output_path, 'w') as f:
        json.dump(reconciled_data, f, indent=2)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import os
    import glob
    
    input_files = glob.glob("reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input file matching 'reconciliated_data_*.json' found.")
    
    input_path = input_files[0]
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list):
        for item in data:
            item['weather_enriched'] = True
    else:
        data['weather_enriched'] = True
    
    output_path = "openmeteo_extended_data_" + os.path.basename(input_path).replace("reconciliated_data_", "")
    with open(output_path, 'w') as f:
        json.dump(data, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import glob
    import os
    
    input_files = glob.glob("openmeteo_extended_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input files matching pattern 'openmeteo_extended_data_*.json' found.")
    
    # Process each input file deterministically (sorted order)
    for input_path in sorted(input_files):
        with open(input_path, 'r') as f:
            data = json.load(f)
    
        # Ensure data is a list of records
        if not isinstance(data, list):
            data = [data]
    
        # Extend each record with additional columns (example: static placeholder values)
        for record in data:
            record.setdefault('extended_column_1', 'default_value')
            record.setdefault('extended_column_2', 0)
    
        # Derive output path deterministically
        base_name = os.path.basename(input_path)
        output_name = base_name.replace("openmeteo_extended_data_", "column_extended_data_")
        output_path = output_name
    
        with open(output_path, 'w') as f:
            json.dump(data, f, separators=(',', ':'))
    return "column_extension"

@op
def save(upstream_0):
    import json
    import csv
    import glob
    import os
    
    input_files = glob.glob("column_extended_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input JSON files found matching pattern 'column_extended_data_*.json'")
    
    # Use the first match deterministically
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
    elif isinstance(data, dict):
        fieldnames = data.keys()
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerow(data)
    else:
        raise ValueError("Input JSON must be a non-empty list of objects or a single object")
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)