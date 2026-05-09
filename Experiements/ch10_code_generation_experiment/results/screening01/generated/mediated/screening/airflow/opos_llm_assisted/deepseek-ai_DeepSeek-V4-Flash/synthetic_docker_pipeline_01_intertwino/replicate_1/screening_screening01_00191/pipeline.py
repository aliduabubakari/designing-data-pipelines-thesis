from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import os
        import glob
        
        input_files = glob.glob('*.csv')
        if not input_files:
            raise FileNotFoundError("No CSV files found matching *.csv")
        
        input_path = input_files[0]
        output_path = f"table_data_{os.path.splitext(os.path.basename(input_path))[0]}.json"
        
        with open(input_path, 'r', newline='') as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        
        table_data = {
            "columns": list(rows[0].keys()) if rows else [],
            "rows": rows
        }
        
        with open(output_path, 'w') as f:
            json.dump(table_data, f, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json, glob, os, re
        
        input_files = sorted(glob.glob("table_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No input files matching table_data_*.json")
        
        all_records = []
        for fpath in input_files:
            with open(fpath, "r") as f:
                data = json.load(f)
                if isinstance(data, list):
                    all_records.extend(data)
                else:
                    all_records.append(data)
        
        # Simple reconciliation: deduplicate by preserving last occurrence
        seen = {}
        for record in all_records:
            key = json.dumps(record, sort_keys=True)
            seen[key] = record
        reconciled = list(seen.values())
        
        # Determine next output index
        existing = glob.glob("reconciliated_data_*.json")
        indices = []
        for fname in existing:
            m = re.search(r"reconciliated_data_(\d+)\.json", fname)
            if m:
                indices.append(int(m.group(1)))
        next_idx = max(indices) + 1 if indices else 1
        out_path = f"reconciliated_data_{next_idx:03d}.json"
        
        with open(out_path, "w") as f:
            json.dump(reconciled, f, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json, glob, os, requests, random, datetime
        
        input_path = glob.glob("reconciliated_data_*.json")[0]
        with open(input_path) as f:
            data = json.load(f)
        
        lat, lon = data.get("latitude", 52.52), data.get("longitude", 13.41)
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
        resp = requests.get(url, timeout=10)
        weather = resp.json().get("current_weather", {})
        
        data["weather"] = weather
        data["enriched_at"] = datetime.datetime.utcnow().isoformat()
        
        ts = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        output_path = f"openmeteo_extended_data_{ts}.json"
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json, glob, os, random, string
        
        input_files = sorted(glob.glob("openmeteo_extended_data_*.json"))
        if not input_files:
            raise FileNotFoundError("No input files found")
        input_path = input_files[0]
        with open(input_path, "r") as f:
            records = json.load(f)
        
        extended = []
        for rec in records:
            rec["extended_id"] = ''.join(random.choices(string.ascii_uppercase + string.digits, k=8))
            rec["source"] = "column_extension"
            extended.append(rec)
        
        suffix = ''.join(random.choices(string.digits, k=6))
        output_path = f"column_extended_data_{suffix}.json"
        with open(output_path, "w") as f:
            json.dump(extended, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json, csv, os, glob
        
        input_dir = "/data"
        output_dir = "/data"
        
        input_files = glob.glob(os.path.join(input_dir, "column_extended_data_*.json"))
        all_rows = []
        for f in sorted(input_files):
            with open(f, "r") as fh:
                data = json.load(fh)
                if isinstance(data, list):
                    all_rows.extend(data)
                else:
                    all_rows.append(data)
        
        output_path = os.path.join(output_dir, "final_output.csv")
        if all_rows:
            with open(output_path, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=all_rows[0].keys())
                writer.writeheader()
                writer.writerows(all_rows)
        else:
            with open(output_path, "w", newline="") as f:
                f.write("")
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
