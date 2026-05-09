from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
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
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import glob
    
    input_files = glob.glob("table_data_*.json")
    reconciled_results = []
    
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            # Minimal deterministic reconciliation logic: deduplicate and sort
            if isinstance(data, list):
                processed = sorted([x for x in set(json.dumps(i, sort_keys=True) for i in data)], key=lambda x: x)
                reconciled = [json.loads(x) for x in processed]
            else:
                reconciled = data
            
            output_path = file_path.replace("table_data_", "reconciliated_data_")
            with open(output_path, 'w') as out_f:
                json.dump(reconciled, out_f)
            reconciled_results.append(output_path)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import glob
    import os
    
    input_files = glob.glob("reconciliated_data_*.json")
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        # Enrichment logic placeholder: In a real scenario, this would call the OpenMeteo API
        # based on coordinates found in the reconciled data.
        for record in data:
            record['weather_properties'] = {} 
        
        output_filename = input_file.replace("reconciliated_data_", "openmeteo_extended_data_")
        with open(output_filename, 'w') as f:
            json.dump(data, f)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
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
                record['data_status'] = 'processed'
        elif isinstance(data, dict):
            data['extension_timestamp'] = data.get('timestamp', 'N/A')
            data['data_status'] = 'processed'
        
        output_path = input_path.replace("openmeteo_extended_data_", "column_extended_data_")
        with open(output_path, 'w') as f:
            json.dump(data, f)
    return "column_extension"

@op
def save(upstream_0):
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
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)