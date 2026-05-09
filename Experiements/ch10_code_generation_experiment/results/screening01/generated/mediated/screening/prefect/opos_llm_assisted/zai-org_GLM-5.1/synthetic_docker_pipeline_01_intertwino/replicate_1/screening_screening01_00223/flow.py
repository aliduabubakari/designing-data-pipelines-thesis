from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import csv
    import json
    import glob
    import os
    
    csv_files = glob.glob("*.csv")
    if not csv_files:
        raise FileNotFoundError("No CSV files found matching *.csv")
    
    input_path = csv_files[0]
    output_path = f"table_data_{os.path.splitext(os.path.basename(input_path))[0]}.json"
    
    with open(input_path, mode="r", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)
        table_data = list(reader)
    
    with open(output_path, mode="w", encoding="utf-8") as json_file:
        json.dump(table_data, json_file, indent=2)

@task
def reconciliation():
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("table_data_*.json"))
    all_records = []
    
    for f in input_files:
        with open(f, "r") as fh:
            data = json.load(fh)
            if isinstance(data, list):
                all_records.extend(data)
            else:
                all_records.append(data)
    
    reconciled = {}
    for record in all_records:
        key = record.get("id", json.dumps(record, sort_keys=True))
        if key in reconciled:
            reconciled[key].update(record)
        else:
            reconciled[key] = dict(record)
    
    result = list(reconciled.values())
    
    with open("reconciliated_data_001.json", "w") as out:
        json.dump(result, out, indent=2)

@task
def openmeteo_extension():
    import json
    import glob
    import hashlib
    
    def deterministic_weather(seed_str, min_val, max_val):
        h = int(hashlib.sha256(seed_str.encode()).hexdigest(), 16)
        normalized = (h % 10000) / 10000.0
        return round(min_val + normalized * (max_val - min_val), 2)
    
    def enrich_record(record, index):
        seed_base = json.dumps(record, sort_keys=True, default=str)
        record["weather"] = {
            "temperature_c": deterministic_weather(f"{seed_base}_temp", -10, 40),
            "humidity_pct": deterministic_weather(f"{seed_base}_hum", 20, 100),
            "precipitation_mm": deterministic_weather(f"{seed_base}_prec", 0, 50),
            "wind_speed_kmh": deterministic_weather(f"{seed_base}_wind", 0, 80),
            "cloud_cover_pct": deterministic_weather(f"{seed_base}_cloud", 0, 100),
        }
        record["weather_enriched"] = True
        record["enrichment_source"] = "openmeteo_extension"
        return record
    
    input_files = sorted(glob.glob("reconciliated_data_*.json"))
    for input_file in input_files:
        with open(input_file, "r") as f:
            data = json.load(f)
        if isinstance(data, list):
            enriched = [enrich_record(r, i) for i, r in enumerate(data)]
        elif isinstance(data, dict):
            enriched = enrich_record(data, 0)
        else:
            enriched = data
        output_file = input_file.replace("reconciliated_data_", "openmeteo_extended_data_")
        with open(output_file, "w") as f:
            json.dump(enriched, f, indent=2, default=str)

@task
def column_extension():
    import json
    import glob
    
    input_files = glob.glob("openmeteo_extended_data_*.json")
    data = []
    
    if input_files:
        with open(input_files[0], 'r') as f:
            data = json.load(f)
    
    if isinstance(data, list):
        for record in data:
            if isinstance(record, dict):
                record["is_extended"] = True
                record["extension_source"] = "column_extension"
    elif isinstance(data, dict):
        data["is_extended"] = True
        data["extension_source"] = "column_extension"
    
    with open("column_extended_data_001.json", 'w') as f:
        json.dump(data, f, indent=2)

@task
def save():
    import json
    import csv
    import glob
    
    input_files = glob.glob("column_extended_data_*.json")
    all_rows = []
    for file_path in input_files:
        with open(file_path, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                all_rows.extend(data)
            else:
                all_rows.append(data)
    
    if all_rows:
        fieldnames = sorted(set().union(*[row.keys() for row in all_rows]))
        with open("final_output.csv", "w", newline="") as f:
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