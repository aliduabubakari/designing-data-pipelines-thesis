from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import pandas as pd
    import glob
    import json
    import os
    
    input_files = glob.glob("*.csv")
    output_data = []
    
    for file in input_files:
        df = pd.read_csv(file)
        table_representation = df.to_dict(orient='records')
        output_data.append({
            "source_file": file,
            "data": table_representation
        })
    
    output_filename = "table_data_output.json"
    with open(output_filename, 'w') as f:
        json.dump(output_data, f, indent=4)

@task
def reconciliation():
    import json
    import glob
    import os
    
    input_files = glob.glob("table_data_*.json")
    reconciled_data = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            # Placeholder for reconciliation logic
            reconciled_entry = {"original_data": data, "status": "reconciled"}
            reconciled_data.append(reconciled_entry)
    
    output_filename = "reconciliated_data_output.json"
    with open(output_filename, 'w') as f:
        json.dump(reconciled_data, f)

@task
def openmeteo_extension():
    import json
    import glob
    import os
    
    input_files = glob.glob("reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input files matching pattern 'reconciliated_data_*.json' found.")
    
    for input_path in input_files:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Placeholder for weather enrichment logic
        # In a real scenario, this would call the OpenMeteo API
        enriched_data = data.copy()
        enriched_data['weather_enrichment'] = {'status': 'processed', 'provider': 'openmeteo_mock'}
        
        base_name = os.path.basename(input_path)
        output_filename = f"openmeteo_extended_data_{base_name.split('_', 2)[-1]}"
        
        with open(output_filename, 'w') as f:
            json.dump(enriched_data, f)

@task
def column_extension():
    import json
    import glob
    import os
    
    input_files = glob.glob("openmeteo_extended_data_*.json")
    extended_records = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                for record in data:
                    record['processed_flag'] = True
                    record['extension_timestamp'] = "2023-10-27T00:00:00Z"
                    extended_records.append(record)
            else:
                data['processed_flag'] = True
                data['extension_timestamp'] = "2023-10-27T00:00:00Z"
                extended_records.append(data)
    
    output_filename = "column_extended_data_output.json"
    with open(output_filename, 'w') as f:
        json.dump(extended_records, f)

@task
def save():
    import pandas as pd
    import json
    import glob
    
    input_files = glob.glob('column_extended_data_*.json')
    combined_data = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                combined_data.extend(data)
            else:
                combined_data.append(data)
    
    df = pd.DataFrame(combined_data)
    df.to_csv('final_output.csv', index=False)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()