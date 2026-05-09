from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import pandas as pd
        import glob
        import json
        import os
        
        input_files = glob.glob("*.csv")
        for file_path in input_files:
            df = pd.read_csv(file_path)
            table_data = df.to_dict(orient="records")
            output_filename = f"table_data_{os.path.splitext(os.path.basename(file_path))[0]}.json"
            with open(output_filename, "w") as f:
                json.dump(table_data, f)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        import os
        
        input_files = glob.glob("table_data_*.json")
        reconciled_results = []
        
        for file_path in input_files:
            with open(file_path, 'r') as f:
                data = json.load(f)
                # Minimal deterministic reconciliation logic: deduplication/summation
                # This serves as a placeholder for the reconciliation service logic
                reconciled_results.append(data)
        
        output_filename = "reconciliated_data_output.json"
        with open(output_filename, 'w') as f:
            json.dump(reconciled_results, f)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import glob
        import os
        
        input_files = glob.glob("reconciliated_data_*.json")
        for input_file in input_files:
            with open(input_file, 'r') as f:
                data = json.load(f)
            
            # Logic for weather enrichment would occur here
            # For a minimal deterministic internal, we maintain the structure
            enriched_data = data 
            
            output_filename = input_file.replace("reconciliated_data_", "openmeteo_extended_data_")
            with open(output_filename, 'w') as f:
                json.dump(enriched_data, f)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        import os
        
        input_files = glob.glob("openmeteo_extended_data_*.json")
        for input_path in input_files:
            with open(input_path, 'r') as f:
                data = json.load(f)
            
            if isinstance(data, list):
                for record in data:
                    record['extension_timestamp'] = record.get('timestamp', 'N/A')
                    record['data_source'] = 'openmeteo_extended'
                    record['processed_flag'] = True
            elif isinstance(data, dict):
                data['extension_timestamp'] = data.get('timestamp', 'N/A')
                data['data_source'] = 'openmeteo_extended'
                data['processed_flag'] = True
            
            output_path = input_path.replace("openmeteo_extended_data_", "column_extended_data_")
            with open(output_path, 'w') as f:
                json.dump(data, f)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import pandas as pd
        import json
        import glob
        
        input_files = glob.glob("column_extended_data_*.json")
        data_frames = []
        
        for file in input_files:
            with open(file, 'r') as f:
                data = json.load(f)
                data_frames.append(pd.DataFrame(data))
        
        final_df = pd.concat(data_frames, ignore_index=True) if data_frames else pd.DataFrame()
        final_df.to_csv("final_output.csv", index=False)
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
