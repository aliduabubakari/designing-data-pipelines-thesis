from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import os
        from pathlib import Path
        
        src_dir = os.environ.get("INPUT_DIR", "./input_csv")
        dst_dir = os.environ.get("OUTPUT_DIR", "./output_table_json")
        os.makedirs(dst_dir, exist_ok=True)
        
        for csv_file in sorted(Path(src_dir).glob("*.csv")):
            with open(csv_file, "r", newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                columns = reader.fieldnames or []
                rows = [list(row.values()) for row in reader]
            out_name = f"table_data_{csv_file.stem}.json"
            with open(os.path.join(dst_dir, out_name), "w", encoding="utf-8") as f:
                json.dump({"columns": columns, "data": rows}, f, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        
        input_files = sorted(glob.glob("table_data_*.json"))
        reconciled_records = []
        seen_hashes = set()
        
        for filepath in input_files:
            with open(filepath, "r", encoding="utf-8") as f:
                data = json.load(f)
                records = data if isinstance(data, list) else [data]
                for record in records:
                    record_str = json.dumps(record, sort_keys=True)
                    if record_str not in seen_hashes:
                        seen_hashes.add(record_str)
                        reconciled_records.append(record)
        
        reconciled_records.sort(key=lambda x: json.dumps(x, sort_keys=True))
        
        output_path = "reconciliated_data_output.json"
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(reconciled_records, f, indent=2, sort_keys=True)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import glob
        import hashlib
        from pathlib import Path
        
        input_pattern = "reconciliated_data_*.json"
        output_pattern = "openmeteo_extended_data_*.json"
        base_dir = Path(".")
        
        input_files = sorted(glob.glob(str(base_dir / input_pattern)))
        output_files = sorted(glob.glob(str(base_dir / output_pattern)))
        
        for in_path, out_path in zip(input_files, output_files):
            with open(in_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            seed = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:8]
            data["weather"] = {
                "temperature_c": int(seed, 16) % 30 - 5,
                "condition": "clear" if int(seed, 16) % 2 == 0 else "cloudy",
                "source": "openmeteo_mock"
            }
            with open(out_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        import os
        
        input_pattern = "openmeteo_extended_data_*.json"
        output_file = "column_extended_data_output.json"
        input_files = sorted(glob.glob(input_pattern))
        all_records = []
        
        for path in input_files:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    all_records.extend(data)
                elif isinstance(data, dict):
                    all_records.append(data)
        
        extended_records = []
        for record in all_records:
            ext = dict(record)
            ext["extension_status"] = "completed"
            ext["extension_version"] = "1.0"
            extended_records.append(ext)
        
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(extended_records, f, indent=2, ensure_ascii=False)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import glob
        import json
        import csv
        
        input_pattern = "column_extended_data_*.json"
        output_file = "final_output.csv"
        
        records = []
        for filepath in sorted(glob.glob(input_pattern)):
            with open(filepath, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    records.extend(data)
                else:
                    records.append(data)
        
        if records:
            fieldnames = list(records[0].keys())
            with open(output_file, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(records)
        else:
            with open(output_file, "w", encoding="utf-8") as f:
                f.write("")
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
