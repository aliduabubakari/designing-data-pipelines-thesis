from prefect import flow, task

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@task
def start_global():
    start_token = {}
    return python_task

@task
def ingestion_pipeline():
    ingestion_output_token = {"status": "ingested", "input": ingestion_input_token}
    return python_task

@task
def ingestion_pipeline_get_city_code_geo():
    import os
    import csv
    
    output_dir = "dags"
    output_file = os.path.join(output_dir, "city_geo_loc_csv.csv")
    os.makedirs(output_dir, exist_ok=True)
    
    city_geo_data = [
        {"city_code": "NYC", "latitude": 40.7128, "longitude": -74.0060},
        {"city_code": "LAX", "latitude": 34.0522, "longitude": -118.2437},
        {"city_code": "CHI", "latitude": 41.8781, "longitude": -87.6298}
    ]
    
    with open(output_file, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["city_code", "latitude", "longitude"])
        writer.writeheader()
        writer.writerows(city_geo_data)

@task
def ingestion_pipeline_get_death_resource_list():
    death_resources_json = {"resources": [], "source": "death_registry", "extracted_at": "2024-01-01T00:00:00Z"}
    return python_task

@task
def ingestion_pipeline_get_nuclear_json():
    nuclear_plants_json = {"nuclear_plants": []}

@task
def ingestion_pipeline_get_thermal_json():
    import json
    from pathlib import Path
    
    file_path = Path("dags") / "thermal_plants.json"
    with open(file_path, "r") as f:
        thermal_plants_json = json.load(f)

@task
def staging_pipeline():
    staging_output_token = staging_input_token
    return python_task

@task
def ingestion_pipeline_get_death_resources():
    import json
    input_path = "dags/death_resources.json"
    output_path = "dags/death_txt_files.txt"
    with open(input_path, "r") as f:
        data = json.load(f)
    extracted_text = "\n".join(data) if isinstance(data, list) else str(data)
    with open(output_path, "w") as f:
        f.write(extracted_text)
    return python_task

@task
def ingestion_pipeline_get_nuclear_data():
    import json
    import csv
    
    with open(nuclear_plants_json, 'r') as infile:
        data = json.load(infile)
    
    if isinstance(data, dict):
        data = [data]
    
    with open(nuclear_csv, 'w', newline='') as outfile:
        if data:
            writer = csv.DictWriter(outfile, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@task
def ingestion_pipeline_get_thermal_data():
    import json
    import csv
    from pathlib import Path
    
    base_path = Path("dags")
    input_path = base_path / "thermal_plants_json"
    output_path = base_path / "thermal_plants_csv"
    
    with open(input_path, "r") as f:
        data = json.load(f)
    
    records = data if isinstance(data, list) else [data]
    
    if records:
        fieldnames = list(records[0].keys())
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)
    return python_task

@task
def end_global():
    result = completion_token
    return python_task

@task
def staging_pipeline_create_death_table():
    input_file = "create_death_table_sql"
    output_table = "deaths_table"

@task
def staging_pipeline_import_nuclear_clean_data():
    import pandas
    df = pandas.read_csv('nuclear_csv')
    df_clean = df.dropna().drop_duplicates()
    df_clean.to_csv('nuclear_clean_datas_csv', index=False)
    return python_task

@task
def ingestion_pipeline_end():
    ingestion_end_token = {"status": "completed"}
    return python_task

@task
def staging_pipeline_load_data_from_ingestion():
    import os
    import json
    
    death_files_path = params.get("death_txt_files", "dags")
    death_data = {}
    imported_files = []
    
    for fname in sorted(os.listdir(death_files_path)):
        if fname.endswith(".txt"):
            with open(os.path.join(death_files_path, fname), "r") as f:
                death_data[fname] = f.read()
            imported_files.append(fname)
    
    redis_client.set("death_raw", json.dumps(death_data))
    redis_client.set("imported_death_files", json.dumps(imported_files))
    
    outputs["death_raw_redis_key"] = "death_raw"
    outputs["imported_death_files_redis_key"] = "imported_death_files"
    return python_task

@task
def staging_pipeline_import_thermal_clean_data():
    import pandas as pd
    
    input_path = "dags/thermal_plants_csv"
    output_path = "dags/thermal_plants_clean_csv"
    
    df = pd.read_csv(input_path)
    
    df = df.drop_duplicates()
    df = df.dropna(how="all")
    for col in df.select_dtypes(include=["object"]).columns:
        df[col] = df[col].str.strip()
    
    df.to_csv(output_path, index=False)
    return python_task

@task
def staging_pipeline_cleanse_death_data():
    death_raw_redis_key = [{"id": 1, "city": "Metropolis", "deaths": 10}, {"id": 2, "city": "Gotham", "deaths": 5}]
    city_geo_loc_csv = [{"city": "Metropolis", "lat": 40.71, "lon": -74.00}, {"city": "Gotham", "lat": 40.71, "lon": -74.00}]
    city_map = {row["city"]: (row["lat"], row["lon"]) for row in city_geo_loc_csv}
    values = []
    for row in death_raw_redis_key:
        if row.get("city") in city_map:
            lat, lon = city_map[row["city"]]
            values.append(f"({row['id']}, '{row['city']}', {row['deaths']}, {lat}, {lon})")
    death_insert_sql = "INSERT INTO death_data (id, city, deaths, lat, lon) VALUES " + ", ".join(values) + ";"
    return python_task

@task
def staging_pipeline_create_power_plants_table():
    sql_query = "CREATE TABLE IF NOT EXISTS power_plants_table (plant_id INT PRIMARY KEY, plant_name VARCHAR(255), capacity_mw NUMERIC);"
    output_table_name = "power_plants_table"

@task
def staging_pipeline_death_emptiness_check():
    is_empty = not death_insert_sql or len(str(death_insert_sql).strip()) == 0
    death_check_token = {"is_empty": is_empty, "check_passed": not is_empty}
    return python_task

@task
def staging_pipeline_create_plant_persist_sql_query():
    import pandas as pd
    
    thermal_df = pd.read_csv(thermal_plants_clean_csv)
    nuclear_df = pd.read_csv(nuclear_clean_datas_csv)
    
    thermal_df["plant_type"] = "thermal"
    nuclear_df["plant_type"] = "nuclear"
    
    common_cols = list(set(thermal_df.columns) & set(nuclear_df.columns))
    plants_df = pd.concat([thermal_df[common_cols], nuclear_df[common_cols]], ignore_index=True)
    
    sql_lines = []
    table_name = "plant"
    for _, row in plants_df.iterrows():
        cols = ", ".join(row.index)
        vals = ", ".join(f"'{str(v).replace(chr(39), chr(39)+chr(39))}'" for v in row.values)
        sql_lines.append(f"INSERT INTO {table_name} ({cols}) VALUES ({vals});")
    
    with open(plant_insert_sql, "w") as f:
        f.write("\n".join(sql_lines))
    return python_task

@task
def staging_pipeline_store_deaths_in_postgres():
    death_insert_sql = "dags/death_insert.sql"
    deaths_table = "deaths_table"
    sql_query = f"INSERT INTO {deaths_table} SELECT * FROM source_data"
    execution_result = {"rows_affected": 0, "status": "simulated_success"}

@task
def staging_pipeline_store_plants_in_postgres():
    input_file_path = "plant_insert_sql"
    output_table_name = "power_plants_table"
    with open(input_file_path, "r") as file_handle:
        sql_query = file_handle.read()

@task
def staging_pipeline_clean_tmp_death_files():
    import json
    
    death_raw = json.loads(kwargs.get("death_raw_redis_key", "[]"))
    sql_path = kwargs.get("death_insert_sql", "")
    
    cleaned = []
    for record in death_raw:
        if not isinstance(record, dict):
            continue
        cleaned_record = {k: v for k, v in record.items() if v is not None}
        if cleaned_record:
            cleaned.append(cleaned_record)
    
    result = {"cleaned_death_state": cleaned, "count": len(cleaned), "sql_source": sql_path}
    return python_task

@task
def staging_pipeline_staging_end():
    staging_end_token = {"status": "completed", "message": "Staging pipeline finished successfully"}
    return python_task

@flow
def global_dag():
    start_global_future = start_global.submit()
    ingestion_pipeline_future = ingestion_pipeline.submit(wait_for=[start_global_future])
    ingestion_pipeline_get_city_code_geo_future = ingestion_pipeline_get_city_code_geo.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_death_resource_list_future = ingestion_pipeline_get_death_resource_list.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_nuclear_json_future = ingestion_pipeline_get_nuclear_json.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_thermal_json_future = ingestion_pipeline_get_thermal_json.submit(wait_for=[ingestion_pipeline_future])
    staging_pipeline_future = staging_pipeline.submit(wait_for=[ingestion_pipeline_future])
    ingestion_pipeline_get_death_resources_future = ingestion_pipeline_get_death_resources.submit(wait_for=[ingestion_pipeline_get_death_resource_list_future])
    ingestion_pipeline_get_nuclear_data_future = ingestion_pipeline_get_nuclear_data.submit(wait_for=[ingestion_pipeline_get_nuclear_json_future])
    ingestion_pipeline_get_thermal_data_future = ingestion_pipeline_get_thermal_data.submit(wait_for=[ingestion_pipeline_get_thermal_json_future])
    end_global_future = end_global.submit(wait_for=[staging_pipeline_future])
    staging_pipeline_create_death_table_future = staging_pipeline_create_death_table.submit(wait_for=[staging_pipeline_future])
    staging_pipeline_import_nuclear_clean_data_future = staging_pipeline_import_nuclear_clean_data.submit(wait_for=[staging_pipeline_future])
    ingestion_pipeline_end_future = ingestion_pipeline_end.submit(wait_for=[ingestion_pipeline_get_city_code_geo_future, ingestion_pipeline_get_death_resources_future, ingestion_pipeline_get_nuclear_data_future, ingestion_pipeline_get_thermal_data_future])
    staging_pipeline_load_data_from_ingestion_future = staging_pipeline_load_data_from_ingestion.submit(wait_for=[staging_pipeline_create_death_table_future])
    staging_pipeline_import_thermal_clean_data_future = staging_pipeline_import_thermal_clean_data.submit(wait_for=[staging_pipeline_future, staging_pipeline_import_nuclear_clean_data_future])
    staging_pipeline_cleanse_death_data_future = staging_pipeline_cleanse_death_data.submit(wait_for=[staging_pipeline_load_data_from_ingestion_future])
    staging_pipeline_create_power_plants_table_future = staging_pipeline_create_power_plants_table.submit(wait_for=[staging_pipeline_future, staging_pipeline_import_thermal_clean_data_future])
    staging_pipeline_death_emptiness_check_future = staging_pipeline_death_emptiness_check.submit(wait_for=[staging_pipeline_cleanse_death_data_future])
    staging_pipeline_create_plant_persist_sql_query_future = staging_pipeline_create_plant_persist_sql_query.submit(wait_for=[staging_pipeline_create_power_plants_table_future])
    staging_pipeline_store_deaths_in_postgres_future = staging_pipeline_store_deaths_in_postgres.submit(wait_for=[staging_pipeline_death_emptiness_check_future])
    staging_pipeline_store_plants_in_postgres_future = staging_pipeline_store_plants_in_postgres.submit(wait_for=[staging_pipeline_create_plant_persist_sql_query_future])
    staging_pipeline_clean_tmp_death_files_future = staging_pipeline_clean_tmp_death_files.submit(wait_for=[staging_pipeline_store_deaths_in_postgres_future])
    staging_pipeline_staging_end_future = staging_pipeline_staging_end.submit(wait_for=[staging_pipeline_death_emptiness_check_future, staging_pipeline_store_plants_in_postgres_future, staging_pipeline_clean_tmp_death_files_future])

if __name__ == '__main__':
    global_dag()