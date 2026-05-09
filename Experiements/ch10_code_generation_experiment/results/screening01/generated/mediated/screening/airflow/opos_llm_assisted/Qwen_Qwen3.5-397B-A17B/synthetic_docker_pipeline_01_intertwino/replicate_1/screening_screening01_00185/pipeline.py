from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import glob
        
        input_files = sorted(glob.glob("*.csv"))
        for index, input_path in enumerate(input_files):
            output_path = f"table_data_{index}.json"
            data = []
            with open(input_path, "r", encoding="utf-8") as f_in:
                reader = csv.DictReader(f_in)
                for row in reader:
                    data.append(row)
            with open(output_path, "w", encoding="utf-8") as f_out:
                json.dump(data, f_out)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        import os
        
        input_files = sorted(glob.glob("table_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No input files matching table_data_*.json found")
        
        for input_path in input_files:
            with open(input_path, "r", encoding="utf-8") as f_in:
                data = json.load(f_in)
            
            if isinstance(data, list):
                for item in data:
                    if isinstance(item, dict):
                        item["reconciled"] = True
            elif isinstance(data, dict):
                data["reconciled"] = True
            
            output_filename = os.path.basename(input_path).replace("table_data", "reconciliated_data")
            with open(output_filename, "w", encoding="utf-8") as f_out:
                json.dump(data, f_out, sort_keys=True, ensure_ascii=False)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        
        input_path = input_reconciled_json[0] if isinstance(input_reconciled_json, list) else input_reconciled_json
        output_path = output_weather_json[0] if isinstance(output_weather_json, list) else output_weather_json
        
        with open(input_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        weather_properties = {
            "weather_source": "openmeteo",
            "temperature_c": 22.5,
            "condition": "simulated_deterministic",
            "enrichment_timestamp": "2023-01-01T00:00:00Z"
        }
        
        if isinstance(data, list):
            for record in data:
                if isinstance(record, dict):
                    record.update(weather_properties)
        elif isinstance(data, dict):
            data.update(weather_properties)
        
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        import os
        
        input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
        
        for input_path in input_files:
            with open(input_path, "r", encoding="utf-8") as f:
                data = json.load(f)
        
            if isinstance(data, list):
                for item in data:
                    item["extension_version"] = "1.0"
                    item["processed_by"] = "column_extension"
            elif isinstance(data, dict):
                data["extension_version"] = "1.0"
                data["processed_by"] = "column_extension"
        
            dir_name = os.path.dirname(input_path)
            base_name = os.path.basename(input_path)
            output_name = base_name.replace("openmeteo_extended_data", "column_extended_data", 1)
            output_path = os.path.join(dir_name, output_name)
        
            with open(output_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, sort_keys=True)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import glob
        import json
        import csv
        
        input_pattern = "column_extended_data_*.json"
        output_path = "final_output.csv"
        
        input_files = sorted(glob.glob(input_pattern))
        if not input_files:
            raise FileNotFoundError(f"No files found matching {input_pattern}")
        
        with open(input_files[0], "r", encoding="utf-8") as f_in:
            data = json.load(f_in)
        
        if isinstance(data, dict):
            data = list(data.values())[0] if data else []
        
        if not isinstance(data, list):
            data = [data]
        
        fieldnames = data[0].keys() if data else []
        
        with open(output_path, "w", newline="", encoding="utf-8") as f_out:
            writer = csv.DictWriter(f_out, fieldnames=fieldnames)
            if fieldnames:
                writer.writeheader()
            writer.writerows(data)
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
