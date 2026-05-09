from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    from pathlib import Path
    
    input_dir = Path(".")
    output_file = input_dir / "table_data_output.json"
    
    table_data = []
    for csv_path in sorted(input_dir.glob("*.csv")):
        with csv_path.open(mode="r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                table_data.append(dict(row))
    
    with output_file.open(mode="w", encoding="utf-8") as f:
        json.dump(table_data, f, indent=2, ensure_ascii=False)

@task
def reconciliation():
    import json
    import glob
    
    input_files = sorted(glob.glob("table_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found matching table_data_*.json")
    
    reconciled_data = []
    for path in input_files:
        with open(path, "r") as f:
            data = json.load(f)
            reconciled_data.extend(data if isinstance(data, list) else [data])
    
    output_path = "reconciliated_data_0.json"
    with open(output_path, "w") as f:
        json.dump(reconciled_data, f, sort_keys=True, indent=2)

@task
def openmeteo_extension():
    import json
    import glob
    
    input_files = sorted(glob.glob("reconciliated_data_*.json"))
    enriched_data = []
    
    for file_path in input_files:
        with open(file_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        enriched_data.extend(payload if isinstance(payload, list) else [payload])
    
    for record in enriched_data:
        record["weather_condition"] = "simulated_clear"
        record["weather_source"] = "openmeteo_extension"
    
    output_file = "openmeteo_extended_data_001.json"
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(enriched_data, f, indent=2, ensure_ascii=False)

@task
def column_extension():
    import json
    import glob
    from datetime import datetime, timezone
    
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    for input_path in input_files:
        with open(input_path, "r") as f:
            data = json.load(f)
        if isinstance(data, dict):
            data = [data]
        processed_at = datetime.now(timezone.utc).isoformat()
        for idx, record in enumerate(data):
            record["processed_at"] = processed_at
            record["record_index"] = idx
        output_path = input_path.replace("openmeteo_extended_data_", "column_extended_data_")
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)

@task
def save():
    import pandas as pd
    df = pd.DataFrame(result) if not isinstance(result, pd.DataFrame) else result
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