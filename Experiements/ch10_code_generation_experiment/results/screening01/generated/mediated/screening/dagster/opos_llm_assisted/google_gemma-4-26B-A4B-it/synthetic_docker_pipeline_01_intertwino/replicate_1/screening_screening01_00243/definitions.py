from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import pandas as pd
    import glob
    import json
    import os
    
    input_pattern = "input_csv"
    output_pattern = "table_data_*.json"
    
    csv_files = glob.glob(input_pattern)
    data_list = []
    
    for file in csv_files:
        df = pd.read_csv(file)
        data_list.append(df.to_dict(orient='records'))
    
    output_filename = "table_data_output.json"
    with open(output_filename, 'w') as f:
        json.dump(data_list, f)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import glob
    import os
    
    input_files = glob.glob("table_data_*.json")
    reconciled_data_list = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            # Placeholder for reconciliation logic
            reconciled_data_list.append(data)
    
    output_filename = "reconciliated_data_output.json"
    with open(output_filename, 'w') as f:
        json.dump(reconciled_data_list, f)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import glob
    import os
    
    input_files = glob.glob("reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input files matching pattern 'reconciliated_data_*.json' found.")
    
    for input_path in input_files:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Placeholder for weather enrichment logic via OpenMeteo API
        # In a real scenario, this would involve requests to OpenMeteo using coordinates from 'data'
        enriched_data = data.copy()
        enriched_data['weather_enrichment'] = {"status": "processed", "provider": "OpenMeteo"}
        
        base_name = os.path.basename(input_path)
        output_filename = f"openmeteo_extended_data_{base_name.split('_')[-1]}"
        
        with open(output_filename, 'w') as f:
            json.dump(enriched_data, f)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import glob
    import os
    
    input_pattern = "openmeteo_extended_data_*.json"
    output_pattern = "column_extended_data_*.json"
    
    input_files = glob.glob(input_pattern)
    processed_files = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list):
            for record in data:
                record['processed_timestamp'] = '2023-10-27T00:00:00Z'
                record['data_status'] = 'extended'
        elif isinstance(data, dict):
            data['processed_timestamp'] = '2023-10-27T00:00:00Z'
            data['data_status'] = 'extended'
    
        base_name = os.path.basename(file_path).replace('openmeteo_extended_data_', 'column_extended_data_')
        output_path = f"column_extended_data_{base_name.split('_')[-1]}"
        
        with open(output_path, 'w') as f:
            json.dump(data, f)
        processed_files.append(output_path)
    
    print(f"Processed {len(processed_files)} files.")
    return "column_extension"

@op
def save(upstream_0):
    import pandas as pd
    import json
    import glob
    
    input_files = glob.glob('column_extended_data_*.json')
    data_list = []
    for file in input_files:
        with open(file, 'r') as f:
            data_list.append(json.load(f))
    
    df = pd.DataFrame(data_list)
    df.to_csv('final_output.csv', index=False)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)