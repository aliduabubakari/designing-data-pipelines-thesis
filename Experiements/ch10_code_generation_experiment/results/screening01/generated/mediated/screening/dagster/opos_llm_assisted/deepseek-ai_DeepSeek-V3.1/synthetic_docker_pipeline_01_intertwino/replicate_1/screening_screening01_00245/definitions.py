from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import os
    
    input_files = [f for f in os.listdir('.') if f.endswith('.csv')]
    if not input_files:
        raise FileNotFoundError("No CSV files found.")
    
    for input_file in input_files:
        with open(input_file, 'r') as csvfile:
            reader = csv.DictReader(csvfile)
            rows = list(reader)
        
        output_file = f"table_data_{os.path.splitext(input_file)[0]}.json"
        with open(output_file, 'w') as jsonfile:
            json.dump(rows, jsonfile)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import os
    
    input_path_pattern = "table_data_*.json"
    output_path_pattern = "reconciliated_data_*.json"
    
    input_files = [f for f in os.listdir('.') if f.startswith('table_data_') and f.endswith('.json')]
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern: " + input_path_pattern)
    
    input_data = []
    for file_name in input_files:
        with open(file_name, 'r') as f:
            input_data.append(json.load(f))
    
    reconciled_data = []
    for data in input_data:
        reconciled_entry = {}
        for key, value in data.items():
            reconciled_entry[key] = value
        reconciled_data.append(reconciled_entry)
    
    output_file_name = output_path_pattern.replace('*', '1')
    with open(output_file_name, 'w') as f:
        json.dump(reconciled_data, f, indent=2)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import os
    import glob
    
    input_files = glob.glob('reconciliated_data_*.json')
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern 'reconciliated_data_*.json'")
    
    input_data = []
    for file_path in input_files:
        with open(file_path, 'r') as f:
            input_data.extend(json.load(f))
    
    if not input_data:
        raise ValueError("Input data is empty")
    
    for record in input_data:
        if 'location' not in record:
            continue
        lat = record['location'].get('lat')
        lon = record['location'].get('lon')
        if lat is None or lon is None:
            continue
        record['weather'] = {
            'temperature': 20.0,
            'humidity': 50.0,
            'condition': 'clear'
        }
    
    output_filename = 'openmeteo_extended_data_1.json'
    with open(output_filename, 'w') as f:
        json.dump(input_data, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import os
    
    input_files = [f for f in os.listdir('.') if f.startswith('openmeteo_extended_data_') and f.endswith('.json')]
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern 'openmeteo_extended_data_*.json'")
    
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        for record in data:
            record['extended_column'] = "example_value"
        
        output_file = input_file.replace('openmeteo_extended_data_', 'column_extended_data_')
        with open(output_file, 'w') as f:
            json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import json
    import csv
    import os
    
    input_path = "column_extended_data_*.json"
    output_path = "final_output.csv"
    
    json_files = [f for f in os.listdir('.') if f.startswith('column_extended_data_') and f.endswith('.json')]
    if not json_files:
        raise FileNotFoundError("No input JSON files found matching pattern")
    
    data = []
    for file in json_files:
        with open(file, 'r') as f:
            data.extend(json.load(f))
    
    if not data:
        raise ValueError("No data found in input files")
    
    with open(output_path, 'w', newline='') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)