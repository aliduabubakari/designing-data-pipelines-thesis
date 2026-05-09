from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def load_and_modify():
    import pandas as pd
    import json
    import glob
    import os
    from pathlib import Path
    
    def load_and_reshape():
        input_files = glob.glob("*.csv")
        all_data = []
        
        for file_path in input_files:
            df = pd.read_csv(file_path)
            records = df.to_dict(orient="records")
            all_data.extend(records)
        
        output_path = "table_data_output.json"
        with open(output_path, "w") as f:
            json.dump(all_data, f, indent=2)
        
        return output_path
    
    result_path = load_and_reshape()

@task
def reconciliation():
    import json
    import glob
    import os
    
    def reconcile_data(input_files, output_path):
        reconciled_data = []
        for file_path in input_files:
            with open(file_path, 'r') as f:
                data = json.load(f)
                if isinstance(data, list):
                    reconciled_data.extend(data)
                else:
                    reconciled_data.append(data)
        with open(output_path, 'w') as f:
            json.dump(reconciled_data, f)
    
    input_pattern = "table_data_*.json"
    output_pattern = "reconciliated_data_{}.json".format(os.getpid())
    input_files = glob.glob(input_pattern)
    reconcile_data(input_files, output_pattern)

@task
def openmeteo_extension():
    import json
    import os
    import glob
    from datetime import datetime
    
    def find_input_file():
        pattern = "reconciliated_data_*.json"
        files = glob.glob(pattern)
        return files[0] if files else None
    
    def generate_output_path(input_path):
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        return f"openmeteo_extended_data_{timestamp}.json"
    
    def enrich_data_with_weather(data):
        if not isinstance(data, list):
            return data
        for record in data:
            if isinstance(record, dict):
                record["weather"] = {"temperature_celsius": 20, "humidity_percent": 50}
        return data
    
    def main():
        input_path = find_input_file()
        if not input_path:
            print("No input file found")
            return
        with open(input_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        enriched_data = enrich_data_with_weather(data)
        output_path = generate_output_path(input_path)
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(enriched_data, f, indent=2)
        print(f"Enriched data written to {output_path}")
    
    if __name__ == "__main__":
        main()

@task
def column_extension():
    import json
    import os
    import glob
    import uuid
    
    input_pattern = "openmeteo_extended_data_*.json"
    input_files = glob.glob(input_pattern)
    
    if not input_files:
        raise FileNotFoundError(f"No input files found matching pattern: {input_pattern}")
    
    for input_file in input_files:
        with open(input_file, 'r') as f:
            data = json.load(f)
    
        if isinstance(data, list):
            for record in data:
                record['is_weekend'] = False
                record['data_source'] = 'openmeteo'
        elif isinstance(data, dict):
            data['is_weekend'] = False
            data['data_source'] = 'openmeteo'
    
        output_id = str(uuid.uuid4())
        output_filename = f"column_extended_data_{output_id}.json"
    
        with open(output_filename, 'w') as f:
            json.dump(data, f, indent=2)

@task
def save():
    import json
    import pandas as pd
    import glob
    import os
    
    input_files = sorted(glob.glob("column_extended_data_*.json"))
    all_data = []
    for file_path in input_files:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, list):
                all_data.extend(data)
            else:
                all_data.append(data)
    
    if all_data:
        df = pd.DataFrame(all_data)
        df.to_csv("final_output.csv", index=False, encoding="utf-8")
    else:
        pd.DataFrame().to_csv("final_output.csv", index=False, encoding="utf-8")

@flow
def pipeline_execution_dag():
    load_and_modify_future = load_and_modify.submit()
    reconciliation_future = reconciliation.submit(wait_for=[load_and_modify_future])
    openmeteo_extension_future = openmeteo_extension.submit(wait_for=[reconciliation_future])
    column_extension_future = column_extension.submit(wait_for=[openmeteo_extension_future])
    save_future = save.submit(wait_for=[column_extension_future])

if __name__ == '__main__':
    pipeline_execution_dag()