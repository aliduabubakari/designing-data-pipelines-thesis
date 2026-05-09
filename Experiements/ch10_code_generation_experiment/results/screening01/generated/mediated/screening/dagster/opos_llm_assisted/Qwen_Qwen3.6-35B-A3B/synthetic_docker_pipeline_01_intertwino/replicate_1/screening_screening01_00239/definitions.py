from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("*.csv"))
    table_data = []
    for filepath in input_files:
        with open(filepath, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                table_data.append(dict(row))
    
    output_path = "table_data_combined.json"
    with open(output_path, mode="w", encoding="utf-8") as f:
        json.dump(table_data, f, indent=2, ensure_ascii=False)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    from pathlib import Path
    
    work_dir = Path(".")
    input_files = sorted(work_dir.glob("table_data_*.json"))
    for input_file in input_files:
        with open(input_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            data["reconciled"] = True
        elif isinstance(data, list):
            data = {"records": data, "reconciled": True}
        else:
            data = {"value": data, "reconciled": True}
        output_file = work_dir / f"reconciliated_{input_file.name}"
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, sort_keys=True)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import glob
    
    input_files = sorted(glob.glob("reconciliated_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input files found matching reconciliated_data_*.json")
    
    with open(input_files[0], "r") as f:
        data = json.load(f)
    
    weather_props = {"condition": "clear", "temperature_c": 20}
    if isinstance(data, list):
        enriched = [dict(item, weather=weather_props) for item in data]
    else:
        enriched = dict(data, weather=weather_props)
    
    with open("openmeteo_extended_data_0.json", "w") as f:
        json.dump(enriched, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    for in_path in input_files:
        with open(in_path, "r") as f:
            data = json.load(f)
        if isinstance(data, list):
            for record in data:
                record["extension_applied"] = True
        else:
            data["extension_applied"] = True
        out_path = os.path.join(os.path.dirname(in_path) or ".", in_path.replace("openmeteo_extended_data_", "column_extended_data_"))
        with open(out_path, "w") as f:
            json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import json
    import csv
    import glob
    
    input_files = sorted(glob.glob("column_extended_data_*.json"))
    records = []
    for path in input_files:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            records.extend(data if isinstance(data, list) else [data])
    
    if records:
        fieldnames = list(records[0].keys())
        with open("final_output.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)
    else:
        with open("final_output.csv", "w", encoding="utf-8") as f:
            f.write("")
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)