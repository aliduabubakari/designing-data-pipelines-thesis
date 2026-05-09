from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import glob
    import os
    input_files = sorted(glob.glob("*.csv"))
    for input_file in input_files:
        with open(input_file, "r", encoding="utf-8", newline="") as f_in:
            data = list(csv.DictReader(f_in))
        base_name = os.path.splitext(os.path.basename(input_file))[0]
        output_file = f"table_data_{base_name}.json"
        with open(output_file, "w", encoding="utf-8") as f_out:
            json.dump(data, f_out, sort_keys=True)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import glob
    import os
    
    input_pattern = "table_data_*.json"
    output_filename = "reconciliated_data_001.json"
    
    input_paths = sorted(glob.glob(input_pattern))
    output_data = []
    
    for path in input_paths:
        with open(path, "r", encoding="utf-8") as f:
            content = json.load(f)
            if isinstance(content, list):
                for row in content:
                    row["reconciled"] = True
                output_data.extend(content)
            else:
                content["reconciled"] = True
                output_data.append(content)
    
    with open(output_filename, "w", encoding="utf-8") as f:
        json.dump(output_data, f, sort_keys=True, indent=2)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import glob
    
    input_files = sorted(glob.glob("reconciliated_data_*.json"))
    if not input_files:
        raise FileNotFoundError("No input file found matching reconciliated_data_*.json")
    input_path = input_files[0]
    output_path = input_path.replace("reconciliated_data", "openmeteo_extended_data")
    
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    weather_properties = {"temperature_2m": 20.0, "rain": 0.0, "source": "openmeteo_mock"}
    if isinstance(data, list):
        enriched_data = [{**record, "weather_properties": weather_properties} for record in data]
    elif isinstance(data, dict):
        enriched_data = {**data, "weather_properties": weather_properties}
    else:
        enriched_data = {"content": data, "weather_properties": weather_properties}
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(enriched_data, f, indent=2, sort_keys=True)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import glob
    import os
    
    input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
    
    for input_path in input_files:
        dir_name = os.path.dirname(input_path)
        base_name = os.path.basename(input_path)
        output_name = base_name.replace("openmeteo", "column", 1)
        output_path = os.path.join(dir_name, output_name) if dir_name else output_name
    
        with open(input_path, "r", encoding="utf-8") as f_in:
            records = json.load(f_in)
    
        if isinstance(records, list):
            for record in records:
                if isinstance(record, dict):
                    record["extension_version"] = "1.0"
                    record["processed"] = True
        elif isinstance(records, dict):
            records["extension_version"] = "1.0"
            records["processed"] = True
    
        with open(output_path, "w", encoding="utf-8") as f_out:
            json.dump(records, f_out, indent=2, sort_keys=True)
    return "column_extension"

@op
def save(upstream_0):
    import glob
    import json
    import csv
    
    input_pattern = "column_extended_data_*.json"
    output_path = "final_output.csv"
    
    input_files = sorted(glob.glob(input_pattern))
    records = []
    
    for file_path in input_files:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, list):
                for item in data:
                    if isinstance(item, dict):
                        records.append(item)
            elif isinstance(data, dict):
                records.append(data)
    
    if records:
        fieldnames = sorted(set().union(*[r.keys() for r in records]))
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)
    else:
        with open(output_path, "w", encoding="utf-8") as f:
            pass
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)