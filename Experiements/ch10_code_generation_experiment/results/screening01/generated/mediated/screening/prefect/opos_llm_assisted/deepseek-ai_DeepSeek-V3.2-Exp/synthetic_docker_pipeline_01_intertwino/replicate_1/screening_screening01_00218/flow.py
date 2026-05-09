from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import pandas as pd
    import json
    import os
    from pathlib import Path
    
    input_files = list(Path('.').glob('*.csv'))
    if not input_files:
        raise FileNotFoundError("No CSV files found matching pattern '*.csv'")
        
    for csv_file in input_files:
        df = pd.read_csv(csv_file)
        table_data = {
            'columns': df.columns.tolist(),
            'data': df.values.tolist(),
            'shape': list(df.shape),
            'dtypes': {col: str(dtype) for col, dtype in df.dtypes.items()}
        }
        output_filename = f"table_data_{csv_file.stem}.json"
        with open(output_filename, 'w') as f:
            json.dump(table_data, f, indent=2)

@task
def reconciliation():
    import json
    import os
    
    input_path = "table_data_*.json"
    output_path = "reconciliated_data_*.json"
    
    input_files = [f for f in os.listdir('.') if f.startswith('table_data_') and f.endswith('.json')]
    if not input_files:
        raise FileNotFoundError("No input file found matching pattern 'table_data_*.json'")
    input_file = input_files[0]
    
    with open(input_file, 'r') as f:
        data = json.load(f)
    
    reconciled_data = data
    
    output_file = output_path.replace('*', 'unique')
    with open(output_file, 'w') as f:
        json.dump(reconciled_data, f)

@task
def openmeteo_extension():
    import json
    import os
    from datetime import datetime
    from pathlib import Path
    
    input_path_pattern = "reconciliated_data_*.json"
    output_path_pattern = "openmeteo_extended_data_*.json"
    
    input_files = list(Path(".").glob(input_path_pattern))
    if not input_files:
        raise FileNotFoundError(f"No files found matching pattern: {input_path_pattern}")
    input_file = sorted(input_files)[-1]
    
    with open(input_file, 'r') as f:
        data = json.load(f)
    
    for record in data:
        record['weather_property'] = "sunny"
        record['temperature'] = 22.5
        record['humidity'] = 65
        record['enriched_at'] = datetime.utcnow().isoformat() + "Z"
    
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    output_filename = output_path_pattern.replace("*", timestamp)
    with open(output_filename, 'w') as f:
        json.dump(data, f, indent=2)

@task
def column_extension():
    import json
    import os
    from pathlib import Path
    
    input_files = sorted(Path('.').glob('openmeteo_extended_data_*.json'))
    if not input_files:
        raise FileNotFoundError("No input files found matching pattern 'openmeteo_extended_data_*.json'")
    input_path = input_files[0]
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    if isinstance(data, list):
        for record in data:
            if isinstance(record, dict):
                record['extended_column'] = 'extended_value'
                record['processed'] = True
    else:
        data = {'extended_column': 'extended_value', 'processed': True}
    
    output_filename = f"column_extended_data_{input_path.stem.split('_')[-1]}.json"
    with open(output_filename, 'w') as f:
        json.dump(data, f, indent=2)

@task
def save():
    import json
    import csv
    import os
    from pathlib import Path
    
    input_files = sorted(Path.cwd().glob("column_extended_data_*.json"))
    all_data = []
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                all_data.extend(data)
            else:
                all_data.append(data)
    
    if all_data:
        keys = all_data[0].keys()
        output_path = Path.cwd() / "final_output.csv"
        with open(output_path, 'w', newline='') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=keys)
            writer.writeheader()
            writer.writerows(all_data)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()