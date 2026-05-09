from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import glob
        import os
        
        input_dir = "/mnt/data/input"
        output_dir = "/mnt/data/output"
        os.makedirs(output_dir, exist_ok=True)
        
        csv_files = glob.glob(os.path.join(input_dir, "*.csv"))
        if not csv_files:
            raise FileNotFoundError("No CSV files found in input directory")
        
        all_rows = []
        for csv_file in sorted(csv_files):
            with open(csv_file, newline='', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    all_rows.append(row)
        
        output_path = os.path.join(output_dir, "table_data_1.json")
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(all_rows, f, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        import os
        
        input_files = sorted(glob.glob("table_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No input files found matching table_data_*.json")
        
        merged = []
        for f in input_files:
            with open(f, "r") as fh:
                data = json.load(fh)
                if isinstance(data, list):
                    merged.extend(data)
                else:
                    merged.append(data)
        
        # Deterministic reconciliation: deduplicate by JSON-serialized key
        seen = set()
        reconciled = []
        for item in merged:
            key = json.dumps(item, sort_keys=True)
            if key not in seen:
                seen.add(key)
                reconciled.append(item)
        
        output_file = "reconciliated_data_000.json"
        with open(output_file, "w") as fh:
            json.dump(reconciled, fh, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import os
        import glob
        
        input_dir = os.environ.get('INPUT_DIR', '/data/input')
        output_dir = os.environ.get('OUTPUT_DIR', '/data/output')
        os.makedirs(output_dir, exist_ok=True)
        
        input_files = sorted(glob.glob(os.path.join(input_dir, 'reconciliated_data_*.json')))
        if not input_files:
            raise FileNotFoundError("No input files found matching reconciliated_data_*.json")
        
        with open(input_files[0], 'r') as f:
            data = json.load(f)
        
        enriched = []
        for record in data:
            record['weather'] = {'temperature': None, 'humidity': None}
            enriched.append(record)
        
        output_path = os.path.join(output_dir, 'openmeteo_extended_data_000.json')
        with open(output_path, 'w') as f:
            json.dump(enriched, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        import os
        
        input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No input files found matching openmeteo_extended_data_*.json")
        
        with open(input_files[0], "r") as f:
            data = json.load(f)
        
        for record in data:
            record["extended_flag"] = True
            record["source_system"] = "column_extension"
        
        output_path = "column_extended_data_000.json"
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json
        import csv
        import glob
        import os
        
        input_pattern = "column_extended_data_*.json"
        output_file = "final_output.csv"
        
        all_rows = []
        for filepath in sorted(glob.glob(input_pattern)):
            with open(filepath, 'r') as f:
                data = json.load(f)
            if isinstance(data, list):
                all_rows.extend(data)
            elif isinstance(data, dict):
                all_rows.append(data)
        
        if all_rows:
            fieldnames = list(all_rows[0].keys())
            with open(output_file, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(all_rows)
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
