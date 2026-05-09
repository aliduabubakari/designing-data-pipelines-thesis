from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    from io import StringIO
    
    # Mock input CSV data for deterministic execution
    csv_input_data = "id,name,value\n1,ItemA,100\n2,ItemB,200"
    input_stream = StringIO(csv_input_data)
    
    # Read CSV and reshape into intermediate table-data representation
    reader = csv.DictReader(input_stream)
    rows = list(reader)
    fieldnames = reader.fieldnames
    
    # Construct the output JSON structure
    table_data = {
        "columns": fieldnames,
        "row_count": len(rows),
        "data": rows
    }
    
    # Serialize to JSON string (simulating output file content)
    output_json = json.dumps(table_data, indent=2)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import glob
    import os
    
    # Read input files matching pattern
    input_files = sorted(glob.glob("table_data_*.json"))
    all_records = []
    
    for filepath in input_files:
        with open(filepath, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                all_records.extend(data)
            elif isinstance(data, dict):
                all_records.append(data)
    
    # Reconciliation: deduplicate and merge records by key
    reconciled = {}
    for record in all_records:
        if isinstance(record, dict):
            key = record.get('id', record.get('key', str(hash(frozenset(record.items())))))
            if key in reconciled:
                reconciled[key].update(record)
            else:
                reconciled[key] = record.copy()
    
    # Write reconciled output
    output_data = list(reconciled.values())
    output_path = "reconciliated_data_output.json"
    with open(output_path, 'w') as f:
        json.dump(output_data, f, indent=2, default=str)
    
    result = {"status": "reconciled", "input_count": len(all_records), "output_count": len(output_data)}
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import glob
    
    # Identify input file
    input_files = glob.glob("reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input file found matching pattern")
    
    # Read input data
    with open(input_files[0], 'r') as f:
        data = json.load(f)
    
    # Enrich with deterministic weather properties
    weather_properties = {
        "temperature_2m": 20.0,
        "relative_humidity_2m": 65,
        "weather_code": 0,
        "wind_speed_10m": 5.5
    }
    
    if isinstance(data, list):
        for record in data:
            if isinstance(record, dict):
                record["weather"] = weather_properties
    elif isinstance(data, dict):
        data["weather"] = weather_properties
    
    # Write output file
    with open("openmeteo_extended_data_001.json", 'w') as f:
        json.dump(data, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    
    # Load the input weather data
    with open(input_weather_json, 'r') as f:
        data = json.load(f)
    
    # Extend records with additional columns
    # We handle both list-based records and single dict objects
    if isinstance(data, list):
        for record in data:
            if isinstance(record, dict):
                record['extension_processed'] = True
                record['data_source'] = 'column_extension_task'
    elif isinstance(data, dict):
        data['extension_processed'] = True
        data['data_source'] = 'column_extension_task'
    
    # Write the extended data to the output file
    with open(output_column_extended_json, 'w') as f:
        json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import pandas as pd
    import glob
    import os
    
    input_files = glob.glob("column_extended_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input JSON files found matching pattern.")
    
    df = pd.read_json(input_files[0])
    df.to_csv("final_output.csv", index=False)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)