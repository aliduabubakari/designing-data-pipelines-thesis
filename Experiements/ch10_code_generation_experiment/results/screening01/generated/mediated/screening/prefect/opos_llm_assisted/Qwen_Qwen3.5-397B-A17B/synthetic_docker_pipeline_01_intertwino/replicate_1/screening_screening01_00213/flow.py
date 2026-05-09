from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    import glob
    import os
    if isinstance(input_csv, list):
        input_files = sorted([str(f) for f in input_csv])
    else:
        pattern = str(input_csv) if '*' in str(input_csv) else os.path.join(str(input_csv), '*.csv')
        input_files = sorted(glob.glob(pattern))
    table_data = []
    for file_path in input_files:
        with open(file_path, 'r', newline='', encoding='utf-8') as f:
            table_data.extend(list(csv.DictReader(f)))
    output_path = str(output_table_json).replace('*', '001', 1) if '*' in str(output_table_json) else str(output_table_json)
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(table_data, f)

@task
def reconciliation():
    import json
    reconciled_data = []
    if isinstance(input_table_json, list):
        for record in input_table_json:
            if isinstance(record, dict):
                record["reconciliation_status"] = "verified"
                record["reconciliation_timestamp"] = "2023-01-01T00:00:00Z"
                reconciled_data.append(record)
    elif isinstance(input_table_json, dict):
        input_table_json["reconciliation_status"] = "verified"
        input_table_json["reconciliation_timestamp"] = "2023-01-01T00:00:00Z"
        reconciled_data.append(input_table_json)
    output_reconciled_json = json.dumps(reconciled_data)

@task
def openmeteo_extension():
    import json
    import glob
    import datetime
    
    input_files = glob.glob("reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input file found matching reconciliated_data_*.json")
    input_path = input_files[0]
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, list):
        for item in data:
            item["weather_properties"] = {"source": "openmeteo", "enriched": True}
    elif isinstance(data, dict):
        data["weather_properties"] = {"source": "openmeteo", "enriched": True}
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = f"openmeteo_extended_data_{timestamp}.json"
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

@task
def column_extension():
    import json
    import glob
    import os
    
    input_pattern = "openmeteo_extended_data_*.json"
    output_file_name = "column_extended_data_result.json"
    
    input_files = sorted(glob.glob(input_pattern))
    if not input_files:
        raise FileNotFoundError(f"No input files found matching {input_pattern}")
    
    input_file = input_files[0]
    
    with open(input_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    if isinstance(data, dict):
        data = [data]
    elif not isinstance(data, list):
        data = []
    
    for record in data:
        if isinstance(record, dict):
            record["is_extended"] = True
            record["extension_source"] = "column_extension_task"
    
    with open(output_file_name, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

@task
def save():
    import pandas as pd
    import glob
    import os
    
    input_src = input_column_extended_json
    output_dst = final_output_csv
    
    if isinstance(input_src, str):
        files = sorted(glob.glob(input_src))
    elif isinstance(input_src, list):
        files = sorted(input_src)
    else:
        files = [input_src]
    
    if not files:
        raise FileNotFoundError("No input files found")
    
    df = pd.concat([pd.read_json(f) for f in files], ignore_index=True)
    out_dir = os.path.dirname(output_dst)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    df.to_csv(output_dst, index=False)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()