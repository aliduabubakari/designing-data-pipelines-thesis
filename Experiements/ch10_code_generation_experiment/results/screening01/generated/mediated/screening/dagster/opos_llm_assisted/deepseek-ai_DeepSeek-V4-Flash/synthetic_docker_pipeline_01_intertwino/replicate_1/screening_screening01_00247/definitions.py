from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import os
    import glob
    
    input_dir = "/data/input"
    output_dir = "/data/output"
    os.makedirs(output_dir, exist_ok=True)
    
    csv_files = glob.glob(os.path.join(input_dir, "*.csv"))
    if not csv_files:
        raise FileNotFoundError("No CSV files found in input directory")
    
    csv_path = csv_files[0]
    with open(csv_path, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    
    headers = list(rows[0].keys()) if rows else []
    table_data = {"headers": headers, "rows": rows}
    
    output_path = os.path.join(output_dir, "table_data_1.json")
    with open(output_path, "w") as f:
        json.dump(table_data, f)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import glob
    import os
    
    input_pattern = "table_data_*.json"
    output_pattern = "reconciliated_data_*.json"
    
    input_files = sorted(glob.glob(input_pattern))
    if not input_files:
        raise FileNotFoundError(f"No input files matching {input_pattern}")
    
    all_records = []
    for fname in input_files:
        with open(fname, 'r') as f:
            data = json.load(f)
            if isinstance(data, list):
                all_records.extend(data)
            else:
                all_records.append(data)
    
    # Simple reconciliation: deduplicate by unique key (assuming 'id' field exists)
    seen = set()
    reconciled = []
    for record in all_records:
        key = record.get('id', hash(json.dumps(record, sort_keys=True)))
        if key not in seen:
            seen.add(key)
            reconciled.append(record)
    
    output_fname = output_pattern.replace('*', 'reconciled')
    with open(output_fname, 'w') as f:
        json.dump(reconciled, f, indent=2)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json, glob, os, requests, time, hashlib
    
    input_pattern = "reconciliated_data_*.json"
    output_pattern = "openmeteo_extended_data_*.json"
    
    input_files = sorted(glob.glob(input_pattern))
    if not input_files:
        raise FileNotFoundError(f"No input files matching {input_pattern}")
    
    input_path = input_files[-1]
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Ensure data is a list of records
    if isinstance(data, dict):
        data = [data]
    
    # Open-Meteo API: free, no key needed
    base_url = "https://api.open-meteo.com/v1/forecast"
    
    for record in data:
        lat = record.get("latitude")
        lon = record.get("longitude")
        if lat is not None and lon is not None:
            params = {
                "latitude": lat,
                "longitude": lon,
                "current_weather": "true",
                "timezone": "auto"
            }
            try:
                resp = requests.get(base_url, params=params, timeout=10)
                resp.raise_for_status()
                weather = resp.json().get("current_weather", {})
                record["weather"] = weather
            except Exception as e:
                record["weather"] = {"error": str(e)}
        else:
            record["weather"] = None
    
    # Deterministic output filename based on input hash
    input_hash = hashlib.md5(input_path.encode()).hexdigest()[:8]
    output_path = f"openmeteo_extended_data_{input_hash}.json"
    
    with open(output_path, 'w') as f:
        json.dump(data, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json, glob, os, re
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found")
    for fname in input_files:
        with open(fname, "r") as f:
            records = json.load(f)
        extended = []
        for rec in records:
            rec["temperature_category"] = "hot" if rec.get("temperature", 0) > 30 else "cold"
            rec["humidity_ratio"] = round(rec.get("humidity", 0) / 100.0, 2)
            extended.append(rec)
        match = re.search(r"_(\d+)", fname)
        suffix = match.group(1) if match else "0"
        outname = f"column_extended_data_{suffix}.json"
        with open(outname, "w") as f:
            json.dump(extended, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import json, csv, os, glob
    
    input_files = sorted(glob.glob("column_extended_data_*.json"))
    all_rows = []
    for fpath in input_files:
        with open(fpath, "r") as f:
            data = json.load(f)
            if isinstance(data, list):
                all_rows.extend(data)
            else:
                all_rows.append(data)
    
    if all_rows:
        fieldnames = list(all_rows[0].keys())
        with open("final_output.csv", "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(all_rows)
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)