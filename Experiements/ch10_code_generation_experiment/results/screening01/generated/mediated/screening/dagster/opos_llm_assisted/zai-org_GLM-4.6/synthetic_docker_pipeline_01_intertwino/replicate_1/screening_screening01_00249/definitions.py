from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def load_and_modify():
    import csv
    import json
    import os
    import glob
    
    input_files = glob.glob("*.csv")
    output_data = []
    
    for file_path in input_files:
        with open(file_path, mode="r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
            table_data = {
                "source_file": os.path.basename(file_path),
                "columns": reader.fieldnames,
                "rows": rows
            }
            output_data.append(table_data)
    
    output_file_path = f"table_data_{os.getpid()}.json"
    with open(output_file_path, mode="w", encoding="utf-8") as f:
        json.dump(output_data, f, indent=2)
    return "load_and_modify"

@op
def reconciliation(upstream_0):
    import json
    import os
    import glob
    
    input_pattern = "table_data_*.json"
    output_pattern = "reconciliated_data_{}.json"
    
    input_files = sorted(glob.glob(input_pattern))
    if not input_files:
        raise FileNotFoundError(f"No input files found matching pattern: {input_pattern}")
    
    input_file = input_files[0]
    with open(input_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    reconciled_data = data
    
    output_file = output_pattern.format(os.path.basename(input_file).split("_", 1)[-1].split(".")[0])
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(reconciled_data, f, indent=2)
    return "reconciliation"

@op
def openmeteo_extension(upstream_0):
    import json
    import os
    import glob
    import pandas as pd
    import requests
    from datetime import datetime
    
    def get_weather_data(latitude, longitude, date_str):
        try:
            url = "https://archive-api.open-meteo.com/v1/archive"
            params = {
                "latitude": latitude,
                "longitude": longitude,
                "start_date": date_str,
                "end_date": date_str,
                "daily": "temperature_2m_mean,precipitation_sum",
                "timezone": "auto"
            }
            response = requests.get(url, params=params, timeout=10)
            response.raise_for_status()
            data = response.json()
            if "daily" in data and data["daily"]["time"]:
                return {
                    "temperature_2m_mean": data["daily"]["temperature_2m_mean"][0],
                    "precipitation_sum": data["daily"]["precipitation_sum"][0]
                }
            return None
        except Exception:
            return None
    
    input_files = glob.glob("/mnt/data/reconciliated_data_*.json")
    if not input_files:
        raise FileNotFoundError("No input reconciled data file found.")
    
    input_path = input_files[0]
    with open(input_path, "r") as f:
        reconciled_data = json.load(f)
    
    extended_records = []
    for record in reconciled_data:
        lat = record.get("latitude")
        lon = record.get("longitude")
        date_str = record.get("date")
        if lat is not None and lon is not None and date_str:
            weather = get_weather_data(lat, lon, date_str)
            if weather:
                record.update(weather)
        extended_records.append(record)
    
    output_filename = f"openmeteo_extended_data_{datetime.now().strftime('%Y%m%d%H%M%S')}.json"
    output_path = os.path.join("/mnt/data", output_filename)
    with open(output_path, "w") as f:
        json.dump(extended_records, f, indent=2)
    return "openmeteo_extension"

@op
def column_extension(upstream_0):
    import json
    import os
    import glob
    
    input_pattern = "openmeteo_extended_data_*.json"
    output_prefix = "column_extended_data_"
    
    input_files = glob.glob(input_pattern)
    if not input_files:
        raise FileNotFoundError(f"No input files found matching pattern: {input_pattern}")
    
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
    
        if isinstance(data, list):
            for record in data:
                if isinstance(record, dict):
                    record['data_source'] = 'openmeteo'
                    record['processing_stage'] = 'column_extended'
        elif isinstance(data, dict):
            data['data_source'] = 'openmeteo'
            data['processing_stage'] = 'column_extended'
    
        base_name = os.path.basename(input_file)
        output_file = output_prefix + base_name.replace("openmeteo_extended_data_", "")
    
        with open(output_file, 'w') as f:
            json.dump(data, f, indent=2)
    return "column_extension"

@op
def save(upstream_0):
    import pandas as pd
    import glob
    import json
    import os
    
    input_files = sorted(glob.glob("column_extended_data_*.json"))
    all_data = []
    for file_path in input_files:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, list):
                all_data.extend(data)
            else:
                all_data.append(data)
    
    if all_data:
        df = pd.DataFrame(all_data)
        df.to_csv("final_output.csv", index=False, encoding="utf-8")
    else:
        pd.DataFrame().to_csv("final_output.csv", index=False, encoding="utf-8")
    return "save"

@job
def pipeline_execution_dag():
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_extension_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_extension_result)
    save_result = save(column_extension_result)