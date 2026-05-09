from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import os
        from pathlib import Path
        
        input_files = list(Path('.').glob('*.csv'))
        output_data = []
        
        for csv_file in input_files:
            with open(csv_file, 'r', newline='', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                output_data.append({
                    'filename': csv_file.name,
                    'headers': reader.fieldnames,
                    'rows': rows,
                    'row_count': len(rows)
                })
        
        output_filename = f'table_data_{len(output_data)}.json'
        with open(output_filename, 'w', encoding='utf-8') as f:
            json.dump(output_data, f, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import os
        
        input_path = None
        for file in os.listdir('.'):
            if file.startswith('table_data_') and file.endswith('.json'):
                input_path = file
                break
        if input_path is None:
            raise FileNotFoundError("No input file matching pattern 'table_data_*.json' found.")
        
        with open(input_path, 'r') as f:
            input_data = json.load(f)
        
        reconciled_data = []
        for item in input_data:
            reconciled_item = item.copy()
            reconciled_item['reconciled'] = True
            reconciled_data.append(reconciled_item)
        
        output_filename = f"reconciliated_data_{os.path.splitext(input_path)[0].split('_')[-1]}.json"
        with open(output_filename, 'w') as f:
            json.dump(reconciled_data, f, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import os
        from datetime import datetime
        import requests
        
        input_files = [f for f in os.listdir('.') if f.startswith('reconciliated_data_') and f.endswith('.json')]
        if not input_files:
            raise FileNotFoundError("No input file found matching pattern 'reconciliated_data_*.json'")
        input_file = input_files[0]
        
        with open(input_file, 'r') as f:
            data = json.load(f)
        
        for record in data:
            if 'latitude' in record and 'longitude' in record:
                lat = record['latitude']
                lon = record['longitude']
                url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
                try:
                    response = requests.get(url, timeout=10)
                    response.raise_for_status()
                    weather_data = response.json()
                    record['weather'] = weather_data.get('current_weather', {})
                except requests.RequestException:
                    record['weather'] = None
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_file = f"openmeteo_extended_data_{timestamp}.json"
        with open(output_file, 'w') as f:
            json.dump(data, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import os
        import glob
        
        input_files = glob.glob('openmeteo_extended_data_*.json')
        if not input_files:
            raise FileNotFoundError("No input files found.")
        input_file = input_files[0]
        with open(input_file, 'r') as f:
            data = json.load(f)
        if isinstance(data, list):
            for record in data:
                record['extended_column'] = 'extended_value'
        else:
            data['extended_column'] = 'extended_value'
        output_file = 'column_extended_data_' + os.path.basename(input_file).split('_', 3)[-1]
        with open(output_file, 'w') as f:
            json.dump(data, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json
        import csv
        import os
        from pathlib import Path
        
        input_path_pattern = "column_extended_data_*.json"
        output_path = "final_output.csv"
        
        input_files = sorted(Path(".").glob(input_path_pattern))
        if not input_files:
            raise FileNotFoundError(f"No files found matching pattern: {input_path_pattern}")
        
        all_data = []
        for file_path in input_files:
            with open(file_path, 'r') as f:
                data = json.load(f)
                if isinstance(data, list):
                    all_data.extend(data)
                else:
                    all_data.append(data)
        
        if not all_data:
            raise ValueError("No data loaded from input files.")
        
        fieldnames = set()
        for row in all_data:
            fieldnames.update(row.keys())
        fieldnames = sorted(fieldnames)
        
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(all_data)
        
        print(f"CSV saved to {output_path} with {len(all_data)} rows.")
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
