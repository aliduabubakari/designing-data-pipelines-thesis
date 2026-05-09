from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import pandas as pd
    import json
    import os
    
    input_csv_path = os.environ.get('INPUT_CSV_PATH')
    output_json_path = os.environ.get('OUTPUT_JSON_PATH')
    
    df = pd.read_csv(input_csv_path)
    table_data = df.to_dict(orient='records')
    
    with open(output_json_path, 'w') as f:
        json.dump(table_data, f)

@task
def reconciliation():
    import json
    import os
    
    input_path = os.path.join('filesystem_data', 'table_data_*.json')
    output_path = os.path.join('filesystem_data', 'reconciliated_data_*.json')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    reconciled_data = data
    
    with open(output_path, 'w') as f:
        json.dump(reconciled_data, f)

@task
def openmeteo_extension():
    import json
    import os
    from datetime import datetime
    
    input_files = [f for f in os.listdir('.') if f.startswith('reconciliated_data_') and f.endswith('.json')]
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern 'reconciliated_data_*.json'")
    
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        for item in data:
            if 'location' in item and 'timestamp' in item:
                item['weather'] = {
                    'temperature': 20.0,
                    'humidity': 50.0,
                    'condition': 'clear'
                }
        
        output_file = f"openmeteo_extended_data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(output_file, 'w') as f:
            json.dump(data, f, indent=2)

@task
def column_extension():
    import json
    import os
    from pathlib import Path
    
    input_files = sorted(Path('.').glob('openmeteo_extended_data_*.json'))
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern 'openmeteo_extended_data_*.json'")
    
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        for record in data:
            record['extended_column'] = None
        
        output_filename = f"column_extended_data_{input_file.stem.split('_')[-1]}.json"
        with open(output_filename, 'w') as f:
            json.dump(data, f, indent=2)

@task
def save():
    import json
    import csv
    import glob
    
    input_files = glob.glob("column_extended_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input JSON files found.")
    
    data = []
    for file in input_files:
        with open(file, 'r') as f:
            data.extend(json.load(f))
    
    if not data:
        raise ValueError("No data to save.")
    
    with open("final_output.csv", 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()