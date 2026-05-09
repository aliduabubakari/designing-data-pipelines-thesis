from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import csv
        import json
        import glob
        import os
        
        input_files = sorted(glob.glob("*.csv"))
        
        for input_path in input_files:
            with open(input_path, mode='r', encoding='utf-8', newline='') as f_in:
                reader = csv.DictReader(f_in)
                table_data = list(reader)
        
            base_name = os.path.splitext(os.path.basename(input_path))[0]
            output_path = f"table_data_{base_name}.json"
            
            with open(output_path, mode='w', encoding='utf-8') as f_out:
                json.dump(table_data, f_out, indent=2)
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import glob
        
        input_files = glob.glob('table_data_*.json')
        output_path = 'reconciliated_data_output.json'
        
        data = []
        if input_files:
            with open(input_files[0], 'r') as f:
                data = json.load(f)
        
        if not isinstance(data, list):
            data = [data] if data else []
        
        for record in data:
            if isinstance(record, dict):
                record['reconciliation_status'] = 'success'
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import glob
        
        input_files = glob.glob('reconciliated_data_*.json')
        if input_files:
            with open(input_files[0], 'r') as f:
                data = json.load(f)
            
            mock_weather_data = {
                "temperature_celsius": 22.5,
                "humidity_percent": 65,
                "wind_speed_kmh": 15,
                "weather_source": "openmeteo_mock"
            }
        
            if isinstance(data, list):
                for record in data:
                    if isinstance(record, dict):
                        record.update(mock_weather_data)
            elif isinstance(data, dict):
                data.update(mock_weather_data)
        
            with open('openmeteo_extended_data_result.json', 'w') as f:
                json.dump(data, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import glob
        from datetime import datetime
        
        input_files = glob.glob("openmeteo_extended_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input file found matching pattern openmeteo_extended_data_*.json")
        
        with open(input_files[0], "r") as f:
            data = json.load(f)
        
        records = data if isinstance(data, list) else data.get("records", [])
        
        for record in records:
            record["processing_timestamp"] = datetime.utcnow().isoformat()
            record["record_source"] = "column_extension_task"
        
        output_path = f"column_extended_data_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}.json"
        with open(output_path, "w") as f:
            json.dump(records, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import pandas as pd
        import glob
        import os
        
        input_files = glob.glob("column_extended_data_*.json")
        if input_files:
            df_list = [pd.read_json(f) for f in input_files]
            combined_df = pd.concat(df_list, ignore_index=True)
            combined_df.to_csv("final_output.csv", index=False)
        else:
            print("No input files found matching pattern.")
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
