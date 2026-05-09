from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        
        with open(input_path, mode='r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            table_data = [row for row in reader]
        
        with open(output_path, mode='w', encoding='utf-8') as jsonfile:
            json.dump(table_data, jsonfile, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        
        input_files = glob.glob('table_data_*.json')
        if input_files:
            with open(input_files[0], 'r') as infile:
                data = json.load(infile)
            data['reconciliation_status'] = 'completed'
            with open('reconciliated_data_001.json', 'w') as outfile:
                json.dump(data, outfile, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import glob
        import os
        from datetime import datetime
        
        input_files = sorted(glob.glob("reconciliated_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No reconciled input file found")
        
        with open(input_files[-1], "r") as f:
            data = json.load(f)
        
        records = data if isinstance(data, list) else data.get("records", [data])
        
        for record in records:
            if "weather" not in record:
                record["weather"] = {
                    "temperature_c": None,
                    "humidity_pct": None,
                    "wind_speed_kmh": None,
                    "precipitation_mm": None,
                    "weather_code": None,
                    "enrichment_source": "openmeteo",
                    "enrichment_timestamp": datetime.utcnow().isoformat() + "Z",
                }
        
        output = {"records": records, "enrichment_source": "openmeteo_extension"} if isinstance(data, dict) and "records" in data else records
        
        timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
        output_path = f"openmeteo_extended_data_{timestamp}.json"
        
        with open(output_path, "w") as f:
            json.dump(output, f, indent=2, default=str)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        import os
        from datetime import datetime
        
        input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
        all_records = []
        for fpath in input_files:
            with open(fpath, "r") as f:
                data = json.load(f)
            if isinstance(data, list):
                records = data
            elif isinstance(data, dict):
                records = data.get("records", data.get("data", [data]))
            else:
                records = [data]
            for rec in records:
                temp = rec.get("temperature_2m", rec.get("temperature", None))
                humidity = rec.get("relative_humidity_2m", rec.get("humidity", None))
                wind_speed = rec.get("wind_speed_10m", rec.get("wind_speed", None))
                if temp is not None:
                    if temp < 10:
                        rec["temp_category"] = "cold"
                    elif temp < 25:
                        rec["temp_category"] = "mild"
                    else:
                        rec["temp_category"] = "hot"
                if humidity is not None:
                    if humidity < 30:
                        rec["humidity_category"] = "dry"
                    elif humidity < 70:
                        rec["humidity_category"] = "moderate"
                    else:
                        rec["humidity_category"] = "humid"
                if wind_speed is not None:
                    if wind_speed < 5:
                        rec["wind_category"] = "calm"
                    elif wind_speed < 15:
                        rec["wind_category"] = "moderate"
                    else:
                        rec["wind_category"] = "strong"
                date_str = rec.get("date", rec.get("time", None))
                if date_str:
                    try:
                        dt = datetime.strptime(str(date_str)[:10], "%Y-%m-%d")
                        month = dt.month
                        if month in (12, 1, 2):
                            rec["season"] = "winter"
                        elif month in (3, 4, 5):
                            rec["season"] = "spring"
                        elif month in (6, 7, 8):
                            rec["season"] = "summer"
                        else:
                            rec["season"] = "autumn"
                    except (ValueError, TypeError):
                        pass
                rec["extended"] = True
            all_records.extend(records)
        
        output_path = f"column_extended_data_{datetime.now().strftime('%Y%m%d%H%M%S')}.json"
        with open(output_path, "w") as f:
            json.dump(all_records, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json
        import csv
        import glob
        
        input_files = glob.glob("column_extended_data_*.json")
        all_records = []
        for file_path in input_files:
            with open(file_path, "r") as f:
                all_records.extend(json.load(f))
        
        if all_records:
            fieldnames = list(all_records[0].keys())
            with open("final_output.csv", "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(all_records)
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
