from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    
    with open(input_csv, mode='r', encoding='utf-8') as csvfile:
        reader = csv.DictReader(csvfile)
        table_data = list(reader)
    
    with open(output_table_json, mode='w', encoding='utf-8') as jsonfile:
        json.dump(table_data, jsonfile, indent=2)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    
    with open(input_table_json, 'r') as f:
        data = json.load(f)
    
    reconciled_data = json.loads(json.dumps(data, sort_keys=True))
    
    with open(output_reconciled_json, 'w') as f:
        json.dump(reconciled_data, f, sort_keys=True, indent=2)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import copy
    
    data = input_reconciled_json
    if not isinstance(data, list):
        data = [data]
    
    result = []
    for i, item in enumerate(data):
        new_item = copy.deepcopy(item)
        new_item['weather_properties'] = {
            'temperature_celsius': 20.0 + (i % 5),
            'wind_speed_kmh': 10.0 + (i % 3),
            'weather_code': 0
        }
        result.append(new_item)
    
    output_weather_json = result
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    
    with open(input_weather_json, 'r') as f:
        data = json.load(f)
    
    records = data if isinstance(data, list) else data.get('records', [data])
    
    for record in records:
        temp = record.get('temperature_2m', record.get('temperature', 0))
        record['temp_category'] = 'hot' if temp > 25 else 'mild' if temp > 10 else 'cold'
        record['is_dry'] = record.get('precipitation', 0) == 0
    
    with open(output_column_extended_json, 'w') as f:
        json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import pandas as pd
    import glob
    
    input_files = glob.glob('column_extended_data_*.json')
    if input_files:
        df = pd.concat([pd.read_json(f) for f in input_files], ignore_index=True)
        df.to_csv('final_output.csv', index=False)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)