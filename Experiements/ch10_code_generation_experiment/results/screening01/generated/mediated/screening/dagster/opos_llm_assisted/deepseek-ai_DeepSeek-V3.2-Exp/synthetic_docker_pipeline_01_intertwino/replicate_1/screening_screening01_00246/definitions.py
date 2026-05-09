from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import pandas as pd
    import json
    import os
    import glob
    
    input_files = glob.glob('*.csv')
    if not input_files:
        raise FileNotFoundError("No CSV files found matching pattern '*.csv'")
        
    output_data = []
    for file_path in input_files:
        df = pd.read_csv(file_path)
        table_name = os.path.splitext(os.path.basename(file_path))[0]
        output_data.append({
            "table_name": table_name,
            "columns": df.columns.tolist(),
            "data": df.values.tolist(),
            "shape": df.shape
        })
        
    output_filename = f"table_data_{len(output_data)}.json"
    with open(output_filename, 'w') as f:
        json.dump(output_data, f, indent=2)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import os
    import glob
    
    input_files = glob.glob('table_data_*.json')
    if not input_files:
        raise FileNotFoundError("No input file matching pattern 'table_data_*.json' found.")
    input_file = input_files[0]
    with open(input_file, 'r') as f:
        data = json.load(f)
    reconciled_data = data
    output_filename = 'reconciliated_data_' + os.path.basename(input_file).split('_', 2)[-1]
    with open(output_filename, 'w') as f:
        json.dump(reconciled_data, f)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import os
    from datetime import datetime
    import requests
    
    input_files = [f for f in os.listdir('.') if f.startswith('reconciliated_data_') and f.endswith('.json')]
    if not input_files:
        raise FileNotFoundError("No input file found matching pattern 'reconciliated_data_*.json'")
    input_file = sorted(input_files)[-1]
    with open(input_file, 'r') as f:
        data = json.load(f)
    
    enriched_data = []
    for record in data:
        if 'latitude' in record and 'longitude' in record:
            lat = record['latitude']
            lon = record['longitude']
            url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
            try:
                response = requests.get(url, timeout=10)
                if response.status_code == 200:
                    weather = response.json()
                    record['weather'] = weather.get('current_weather', {})
                else:
                    record['weather'] = None
            except Exception:
                record['weather'] = None
        else:
            record['weather'] = None
        enriched_data.append(record)
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = f"openmeteo_extended_data_{timestamp}.json"
    with open(output_file, 'w') as f:
        json.dump(enriched_data, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import os
    import glob
    
    input_files = glob.glob('openmeteo_extended_data_*.json')
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern 'openmeteo_extended_data_*.json'")
    input_file = input_files[0]
    
    with open(input_file, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list):
        for record in data:
            if isinstance(record, dict):
                record['extended_column'] = 'extended_value'
                if 'temperature_2m' in record:
                    record['temp_fahrenheit'] = record['temperature_2m'] * 9/5 + 32
                if 'precipitation' in record:
                    record['precipitation_category'] = 'high' if record['precipitation'] > 5.0 else 'low'
    else:
        data = {'extended_column': 'extended_value'}
    
    output_file = 'column_extended_data_' + os.path.basename(input_file).split('_', 3)[-1]
    with open(output_file, 'w') as f:
        json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import json
    import csv
    import os
    from pathlib import Path
    
    input_files = sorted(Path('.').glob('column_extended_data_*.json'))
    if not input_files:
        raise FileNotFoundError("No input JSON files found matching pattern 'column_extended_data_*.json'")
    
    all_data = []
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                all_data.extend(data)
            else:
                all_data.append(data)
    
    if not all_data:
        raise ValueError("No data loaded from input files")
    
    output_path = Path('final_output.csv')
    fieldnames = all_data[0].keys() if all_data else []
    with open(output_path, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_data)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)