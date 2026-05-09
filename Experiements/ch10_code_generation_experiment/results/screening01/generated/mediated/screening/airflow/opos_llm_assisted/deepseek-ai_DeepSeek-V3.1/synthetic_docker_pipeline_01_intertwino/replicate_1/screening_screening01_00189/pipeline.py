from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import pandas as pd
        import json
        import os
        
        input_files = [f for f in os.listdir('.') if f.endswith('.csv')]
        if not input_files:
            raise FileNotFoundError("No CSV files found.")
        
        for csv_file in input_files:
            df = pd.read_csv(csv_file)
            table_data = {
                "columns": list(df.columns),
                "data": df.values.tolist()
            }
            output_filename = f"table_data_{os.path.splitext(csv_file)[0]}.json"
            with open(output_filename, 'w') as f:
                json.dump(table_data, f, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import os
        
        input_path = os.environ.get('INPUT_TABLE_JSON_PATH')
        output_path = os.environ.get('OUTPUT_RECONCILED_JSON_PATH')
        
        if not input_path or not output_path:
            raise ValueError("Input or output path environment variables are not set.")
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Placeholder reconciliation logic: identity transformation
        reconciled_data = data
        
        with open(output_path, 'w') as f:
            json.dump(reconciled_data, f, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import os
        import requests
        from datetime import datetime
        
        input_path_pattern = "reconciliated_data_*.json"
        output_path_pattern = "openmeteo_extended_data_*.json"
        
        input_files = [f for f in os.listdir('.') if f.startswith('reconciliated_data_') and f.endswith('.json')]
        if not input_files:
            raise FileNotFoundError("No input files found matching pattern.")
        
        for input_file in input_files:
            with open(input_file, 'r') as f:
                data = json.load(f)
            
            enriched_data = []
            for record in data:
                lat = record.get('latitude')
                lon = record.get('longitude')
                if lat is None or lon is None:
                    continue
                
                url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
                response = requests.get(url)
                if response.status_code == 200:
                    weather_data = response.json()
                    record['weather'] = weather_data.get('current_weather', {})
                else:
                    record['weather'] = None
                
                enriched_data.append(record)
            
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            output_file = f"openmeteo_extended_data_{timestamp}.json"
            with open(output_file, 'w') as f:
                json.dump(enriched_data, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import os
        import glob
        
        input_pattern = "openmeteo_extended_data_*.json"
        output_pattern = "column_extended_data_*.json"
        
        input_files = glob.glob(input_pattern)
        if not input_files:
            raise FileNotFoundError(f"No files found matching pattern: {input_pattern}")
        
        for input_file in input_files:
            with open(input_file, 'r') as f:
                data = json.load(f)
            
            if isinstance(data, list):
                for record in data:
                    record['extended_column'] = 'default_value'
            else:
                data['extended_column'] = 'default_value'
            
            base_name = os.path.basename(input_file)
            output_file = output_pattern.replace('*', base_name.split('_', 3)[-1].split('.')[0])
            
            with open(output_file, 'w') as f:
                json.dump(data, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json
        import csv
        import os
        
        input_path = os.path.join(os.getcwd(), 'column_extended_data_*.json')
        output_path = os.path.join(os.getcwd(), 'final_output.csv')
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        if isinstance(data, list) and len(data) > 0:
            fieldnames = list(data[0].keys())
            with open(output_path, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
        else:
            with open(output_path, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([])
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
