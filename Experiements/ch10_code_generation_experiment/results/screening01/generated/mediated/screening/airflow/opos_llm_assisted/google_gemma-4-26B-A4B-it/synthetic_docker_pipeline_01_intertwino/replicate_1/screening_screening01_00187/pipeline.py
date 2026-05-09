from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import pandas as pd
        import glob
        import json
        import os
        
        input_pattern = "input_csv"
        output_pattern = "table_data_*.json"
        
        csv_files = glob.glob(input_pattern)
        extracted_data = []
        
        for file in csv_files:
            df = pd.read_csv(file)
            extracted_data.append(df.to_dict(orient='records'))
        
        output_filename = "table_data_output.json"
        with open(output_filename, 'w') as f:
            json.dump(extracted_data, f)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        import os
        
        input_files = glob.glob("table_data_*.json")
        reconciled_data_list = []
        
        for file_path in input_files:
            with open(file_path, 'r') as f:
                data = json.load(f)
                # Placeholder for reconciliation logic: in a real scenario, 
                # this would involve comparing values against a service or ruleset.
                reconciled_entry = {"original_data": data, "status": "reconciled"}
                reconciled_data_list.append(reconciled_entry)
        
        output_filename = "reconciliated_data_output.json"
        with open(output_filename, 'w') as f:
            json.dump(reconciled_data_list, f)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import glob
        import os
        
        input_files = glob.glob("reconciliated_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input files matching pattern 'reconciliated_data_*.json' found.")
        
        for input_path in input_files:
            with open(input_path, 'r') as f:
                data = json.load(f)
            
            # Placeholder for weather enrichment logic
            # In a real scenario, this would call the OpenMeteo API
            enriched_data = data.copy()
            enriched_data['weather_enrichment'] = {
                'status': 'success',
                'provider': 'OpenMeteo',
                'data': {}
            }
            
            base_name = os.path.basename(input_path).replace('reconciliated_data_', 'openmeteo_extended_data_')
            output_path = os.path.join(os.path.dirname(input_path), base_name)
            
            with open(output_path, 'w') as f:
                json.dump(enriched_data, f)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        import os
        
        input_pattern = "openmeteo_extended_data_*.json"
        output_pattern = "column_extended_data_*.json"
        
        input_files = glob.glob(input_pattern)
        processed_files = []
        
        for file_path in input_files:
            with open(file_path, 'r') as f:
                data = json.load(f)
            
            if isinstance(data, list):
                for record in data:
                    record['extended_at'] = 'processed'
                    record['status'] = 'enriched'
            elif isinstance(data, dict):
                data['extended_at'] = 'processed'
                data['status'] = 'enriched'
            
            base_name = os.path.basename(file_path).replace('openmeteo_extended_data_', 'column_extended_data_')
            output_path = base_name
            
            with open(output_path, 'w') as f:
                json.dump(data, f)
            processed_files.append(output_path)
        
        print(f"Processed {len(processed_files)} files.")
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import pandas as pd
        import json
        import glob
        import os
        
        input_files = glob.glob('column_extended_data_*.json')
        data_list = []
        
        for file_path in input_files:
            with open(file_path, 'r') as f:
                data_list.append(json.load(f))
        
        df = pd.DataFrame(data_list)
        df.to_csv('final_output.csv', index=False)
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
