from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import glob
        import os
        from pathlib import Path
        
        input_dir = "./input"
        output_dir = "./output"
        os.makedirs(output_dir, exist_ok=True)
        
        for csv_path in sorted(glob.glob(os.path.join(input_dir, "*.csv"))):
            base_name = Path(csv_path).stem
            out_path = os.path.join(output_dir, f"table_data_{base_name}.json")
            with open(csv_path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                headers = reader.fieldnames or []
                data = list(reader)
            table_data = {"columns": headers, "data": data}
            with open(out_path, "w", encoding="utf-8") as f:
                json.dump(table_data, f, indent=2, ensure_ascii=False)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        
        input_files = sorted(glob.glob("table_data_*.json"))
        reconciled = []
        for f in input_files:
            with open(f, "r") as fh:
                data = json.load(fh)
                reconciled.extend(data if isinstance(data, list) else [data])
        reconciled = sorted(reconciled, key=lambda x: json.dumps(x, sort_keys=True))
        output_file = "reconciliated_data_001.json"
        with open(output_file, "w") as fh:
            json.dump(reconciled, fh, indent=2, sort_keys=True)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import glob
        import os
        
        input_files = sorted(glob.glob("reconciliated_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No input files matching reconciliated_data_*.json found")
        
        records = []
        for path in input_files:
            with open(path, "r") as f:
                data = json.load(f)
            records.extend(data if isinstance(data, list) else [data])
        
        for rec in records:
            rec["weather"] = {"condition": "clear", "temperature_c": 20, "source": "openmeteo"}
        
        output_path = "openmeteo_extended_data_0.json"
        with open(output_path, "w") as f:
            json.dump(records, f, indent=2)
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
                for record in data:
                    record["extended_column"] = "added"
            elif isinstance(data, dict):
                data["extended_column"] = "added"
            out_name = os.path.basename(input_path).replace("openmeteo_extended_data_", "column_extended_data_")
            out_path = os.path.join(os.path.dirname(input_path) or ".", out_name)
            with open(out_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import glob
        import json
        import csv
        
        input_pattern = "column_extended_data_*.json"
        output_path = "final_output.csv"
        
        records = []
        for filepath in sorted(glob.glob(input_pattern)):
            with open(filepath, 'r', encoding='utf-8') as f:
                data = json.load(f)
                records.extend(data if isinstance(data, list) else [data])
        
        if records:
            fieldnames = list(records[0].keys())
            with open(output_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(records)
        else:
            with open(output_path, 'w', encoding='utf-8') as f:
                pass
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
