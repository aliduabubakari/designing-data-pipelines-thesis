from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    import os
    import glob
    
    input_files = glob.glob('*.csv')
    if not input_files:
        raise FileNotFoundError("No CSV files found matching *.csv")
    
    input_path = input_files[0]
    with open(input_path, 'r', newline='') as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    
    table_data = {
        "columns": list(rows[0].keys()) if rows else [],
        "rows": rows
    }
    
    output_path = "table_data_output.json"
    with open(output_path, 'w') as f:
        json.dump(table_data, f, indent=2)

@task
def reconciliation():
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("table_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files matching table_data_*.json found")
    
    reconciled_data = []
    for filepath in input_files:
        with open(filepath, "r") as f:
            data = json.load(f)
        if isinstance(data, list):
            reconciled_data.extend(data)
        else:
            reconciled_data.append(data)
    
    output_path = "reconciliated_data_0.json"
    with open(output_path, "w") as f:
        json.dump(reconciled_data, f, indent=2)

@task
def openmeteo_extension():
    import json
    import glob
    import os
    import requests
    from datetime import datetime
    
    input_files = sorted(glob.glob("reconciliated_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found")
    
    input_data = []
    for f in input_files:
        with open(f, "r") as fh:
            input_data.extend(json.load(fh))
    
    enriched = []
    for record in input_data:
        lat = record.get("latitude", 0)
        lon = record.get("longitude", 0)
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        weather = resp.json().get("current_weather", {})
        record["weather"] = weather
        enriched.append(record)
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = f"openmeteo_extended_data_{timestamp}.json"
    with open(output_path, "w") as f:
        json.dump(enriched, f, indent=2)

@task
def column_extension():
    import json, glob, os, random, string
    
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found")
    
    for fname in input_files:
        with open(fname, "r") as f:
            records = json.load(f)
        extended = []
        for rec in records:
            rec["extended_id"] = ''.join(random.choices(string.ascii_lowercase + string.digits, k=8))
            rec["source_file"] = os.path.basename(fname)
            extended.append(rec)
        suffix = fname.split("_")[-1] if "_" in fname else "default"
        outname = f"column_extended_data_{suffix}"
        with open(outname, "w") as f:
            json.dump(extended, f, indent=2)

@task
def save():
    import json, csv, os, glob
    
    input_pattern = "column_extended_data_*.json"
    output_file = "final_output.csv"
    
    input_files = sorted(glob.glob(input_pattern))
    all_rows = []
    for fname in input_files:
        with open(fname, "r") as f:
            data = json.load(f)
            if isinstance(data, list):
                all_rows.extend(data)
            else:
                all_rows.append(data)
    
    if all_rows:
        fieldnames = list(all_rows[0].keys())
        with open(output_file, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(all_rows)

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()