from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import pandas as pd
    import glob
    import json
    import os
    
    input_files = glob.glob("*.csv")
    processed_data = []
    
    for file in input_files:
        df = pd.read_csv(file)
        table_repr = df.to_dict(orient="records")
        processed_data.append({"source": file, "data": table_repr})
    
    output_filename = "table_data_output.json"
    with open(output_filename, "w") as f:
        json.dump(processed_data, f)

@task
def reconciliation():
    import json
    import glob
    import os
    
    input_files = glob.glob("table_data_*.json")
    reconciled_results = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            # Minimal deterministic reconciliation logic: deduplication/summation
            # This serves as a placeholder for the reconciliation service logic
            reconciled_results.append(data)
    
    output_filename = "reconciliated_data_output.json"
    with open(output_filename, 'w') as f:
        json.dump(reconciled_results, f)

@task
def openmeteo_extension():
    import json
    import glob
    import os
    
    input_files = glob.glob("reconciliated_data_*.json")
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        # Logic for weather enrichment would occur here
        # For a minimal deterministic internal, we maintain the structure
        enriched_data = data 
        
        output_filename = input_file.replace("reconciliated_data_", "openmeteo_extended_data_")
        with open(output_filename, 'w') as f:
            json.dump(enriched_data, f)

@task
def column_extension():
    import json
    import glob
    import os
    
    input_files = glob.glob("openmeteo_extended_data_*.json")
    for input_path in input_files:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list):
            for record in data:
                record['extension_timestamp'] = record.get('timestamp', 'N/A')
                record['data_source'] = 'openmeteo_extended'
                record['processed_flag'] = True
        elif isinstance(data, dict):
            data['extension_timestamp'] = data.get('timestamp', 'N/A')
            data['data_source'] = 'openmeteo_extended'
            data['processed_flag'] = True
        
        output_path = input_path.replace("openmeteo_extended_data_", "column_extended_data_")
        with open(output_path, 'w') as f:
            json.dump(data, f)

@task
def save():
    import pandas as pd
    import json
    import glob
    
    input_files = glob.glob("column_extended_data_*.json")
    data_list = []
    for file in input_files:
        with open(file, 'r') as f:
            data_list.append(json.load(f))
    
    df = pd.DataFrame(data_list)
    df.to_csv("final_output.csv", index=False)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()