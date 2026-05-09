from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator

with DAG(dag_id="pipeline_execution_dag", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_load_and_modify():
        import json
        import csv
        import glob
        import os
        
        def load_and_modify():
            input_files = glob.glob("*.csv")
            for input_file in input_files:
                with open(input_file, "r", newline="", encoding="utf-8") as f_in:
                    reader = csv.DictReader(f_in)
                    data = [row for row in reader]
                base_name = os.path.splitext(os.path.basename(input_file))[0]
                output_file = f"table_data_{base_name}.json"
                with open(output_file, "w", encoding="utf-8") as f_out:
                    json.dump(data, f_out, indent=2)
        
        load_and_modify()
    load_and_modify = PythonOperator(task_id="load_and_modify", python_callable=_fn_load_and_modify)
    def _fn_reconciliation():
        import json
        import os
        import glob
        
        input_files = glob.glob("table_data_*.json")
        if not input_files:
            raise FileNotFoundError("No input files found matching pattern 'table_data_*.json'")
        
        input_file = input_files[0]
        with open(input_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        
        if isinstance(data, list):
            reconciled_data = [item for item in data if item is not None]
        else:
            reconciled_data = data
        
        output_file = "reconciliated_data_" + os.path.basename(input_file).replace("table_data_", "")
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(reconciled_data, f, indent=2)
    reconciliation = PythonOperator(task_id="reconciliation", python_callable=_fn_reconciliation)
    def _fn_openmeteo_extension():
        import json
        import os
        import glob
        from datetime import datetime
        
        # Define input and output paths
        input_dir = "/data/filesystem_data"
        output_dir = "/data/filesystem_data"
        
        # Find the most recent input file
        input_files = sorted(glob.glob(os.path.join(input_dir, "reconciliated_data_*.json")))
        if not input_files:
            raise FileNotFoundError("No input reconciliated_data_*.json file found.")
        input_path = input_files[-1]
        
        # Generate output filename with timestamp
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        output_filename = f"openmeteo_extended_data_{timestamp}.json"
        output_path = os.path.join(output_dir, output_filename)
        
        # Load input data
        with open(input_path, "r") as f:
            data = json.load(f)
        
        # Enrich data with placeholder weather properties
        if isinstance(data, list):
            for record in data:
                record["weather_temp_c"] = 22.5
                record["weather_condition"] = "sunny"
        elif isinstance(data, dict):
            data["weather_temp_c"] = 22.5
            data["weather_condition"] = "sunny"
        
        # Write enriched data to output file
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)
    openmeteo_extension = PythonOperator(task_id="openmeteo_extension", python_callable=_fn_openmeteo_extension)
    def _fn_column_extension():
        import json
        import os
        import glob
        from datetime import datetime
        
        def process_record(record):
            record['processing_timestamp'] = datetime.utcnow().isoformat() + 'Z'
            record['data_source'] = 'openmeteo_extended'
            record['record_id'] = hash(str(record))
            return record
        
        input_files = glob.glob('openmeteo_extended_data_*.json')
        if not input_files:
            raise FileNotFoundError('No input files found matching pattern openmeteo_extended_data_*.json')
        
        output_data = []
        for input_file in input_files:
            with open(input_file, 'r') as f:
                data = json.load(f)
                if isinstance(data, list):
                    output_data.extend([process_record(r) for r in data])
                else:
                    output_data.append(process_record(data))
        
        output_filename = f'column_extended_data_{datetime.utcnow().strftime("%Y%m%d%H%M%S")}.json'
        with open(output_filename, 'w') as f:
            json.dump(output_data, f, indent=2)
    column_extension = PythonOperator(task_id="column_extension", python_callable=_fn_column_extension)
    def _fn_save():
        import json
        import pandas as pd
        import glob
        import os
        
        input_files = sorted(glob.glob("column_extended_data_*.json"))
        all_data = []
        for f in input_files:
            with open(f, "r") as file:
                data = json.load(file)
                if isinstance(data, list):
                    all_data.extend(data)
                else:
                    all_data.append(data)
        
        if all_data:
            df = pd.DataFrame(all_data)
            df.to_csv("final_output.csv", index=False)
        else:
            pd.DataFrame().to_csv("final_output.csv", index=False)
    save = PythonOperator(task_id="save", python_callable=_fn_save)

    column_extension >> save
    load_and_modify >> reconciliation
    openmeteo_extension >> column_extension
    reconciliation >> openmeteo_extension
