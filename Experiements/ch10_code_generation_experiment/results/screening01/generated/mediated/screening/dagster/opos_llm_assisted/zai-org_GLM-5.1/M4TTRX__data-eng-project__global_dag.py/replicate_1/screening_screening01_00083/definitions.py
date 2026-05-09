from dagster import op, job

SCHEDULE = {'enabled': False, 'cron': None, 'timezone': None, 'catchup': False, 'max_active_runs': None}

@op
def start_global():
    start_token = {}
    return python_task

@op
def ingestion_pipeline(upstream_0):
    ingestion_output_token = {"status": "success", "data": ingestion_input_token}
    return python_task

@op
def ingestion_pipeline_get_city_code_geo(upstream_0):
    import os
    output_file = "city_geo_loc_csv.csv"
    csv_data = "city_code,latitude,longitude\nNYC,40.7128,-74.0060\nLAX,34.0522,-118.2437\nCHI,41.8781,-87.6298\n"
    with open(output_file, "w", encoding="utf-8") as f:
        f.write(csv_data)
    return "ingestion_pipeline_get_city_code_geo"

@op
def ingestion_pipeline_get_death_resource_list(upstream_0):
    import json
    from pathlib import Path
    
    base_path = Path("dags")
    death_resources_path = base_path / "death_resources.json"
    
    with open(death_resources_path, "r") as f:
        death_resources = json.load(f)
    
    result = death_resources
    return python_task

@op
def ingestion_pipeline_get_nuclear_json(upstream_0):
    import json
    from pathlib import Path
    
    output_path = Path("dags") / "nuclear_plants.json"
    if output_path.exists():
        with open(output_path, 'r') as f:
            nuclear_plants_json = json.load(f)
    else:
        nuclear_plants_json = {"plants": []}
    return "ingestion_pipeline_get_nuclear_json"

@op
def ingestion_pipeline_get_thermal_json(upstream_0):
    import json
    with open('dags/thermal_plants.json', 'r') as f:
        thermal_plants_json = json.load(f)
    return "ingestion_pipeline_get_thermal_json"

@op
def staging_pipeline(upstream_0):
    staging_output_token = staging_input_token
    return python_task

@op
def ingestion_pipeline_get_death_resources(upstream_0):
    import json
    import os
    
    base_path = "dags"
    
    # Read input JSON
    input_file = os.path.join(base_path, "death_resources.json")
    with open(input_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    # Extract text content from JSON resources
    output_lines = []
    resources = data if isinstance(data, list) else [data]
    
    for item in resources:
        if isinstance(item, dict):
            name = item.get("name", item.get("title", "unknown"))
            content = item.get("content", item.get("text", item.get("description", "")))
            output_lines.append(f"--- {name} ---")
            output_lines.append(str(content))
            output_lines.append("")
        else:
            output_lines.append(str(item))
    
    # Write output text file
    output_file = os.path.join(base_path, "death_txt_files.txt")
    with open(output_file, "w", encoding="utf-8") as f:
        f.write("\n".join(output_lines))
    return python_task

@op
def ingestion_pipeline_get_nuclear_data(upstream_0):
    import pandas as pd
    df = pd.read_json(nuclear_plants_json)
    df.to_csv(nuclear_csv, index=False)
    return python_task

@op
def ingestion_pipeline_get_thermal_data(upstream_0):
    import json
    import csv
    
    with open(thermal_plants_json, 'r', encoding='utf-8') as infile:
        data = json.load(infile)
    
    with open(thermal_plants_csv, 'w', newline='', encoding='utf-8') as outfile:
        if isinstance(data, list) and data:
            writer = csv.DictWriter(outfile, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    return python_task

@op
def end_global(upstream_0):
    _ = completion_token
    return python_task

@op
def staging_pipeline_create_death_table(upstream_0):
    input_sql_file = "create_death_table_sql"
    output_table = "deaths_table"
    source_integration = "conn_filesystem"
    target_integration = "conn_postgres"
    return "staging_pipeline_create_death_table"

@op
def staging_pipeline_import_nuclear_clean_data(upstream_0):
    import pandas as pd
    df = pd.read_csv(nuclear_csv)
    df.dropna().to_csv(nuclear_clean_datas_csv, index=False)
    return python_task

@op
def ingestion_pipeline_end(upstream_0, upstream_1, upstream_2, upstream_3):
    ingestion_end_token = {"status": "completed", "pipeline": "ingestion_pipeline_end"}
    return python_task

@op
def staging_pipeline_load_data_from_ingestion(upstream_0):
    imported_death_files_redis_key = death_txt_files if isinstance(death_txt_files, list) else [death_txt_files]
    death_raw_redis_key = "raw_death_data"
    return python_task

@op
def staging_pipeline_import_thermal_clean_data(upstream_0, upstream_1):
    import pandas as pd
    df = pd.read_csv(thermal_plants_csv)
    df = df.dropna()
    df.to_csv(thermal_plants_clean_csv, index=False)
    return python_task

@op
def staging_pipeline_cleanse_death_data(upstream_0):
    import json
    import csv
    import redis
    
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    
    raw = r.get("death_raw_redis_key")
    death_records = json.loads(raw) if raw else []
    
    city_geo = {}
    with open("city_geo_loc_csv", "r") as f:
        for row in csv.DictReader(f):
            city_geo[row.get("city", "").strip()] = {
                "latitude": row.get("latitude", ""),
                "longitude": row.get("longitude", ""),
            }
    
    def escape(val):
        return str(val).replace("'", "''")
    
    sql_lines = []
    for rec in death_records:
        city = rec.get("city", "").strip()
        rec["city"] = city
        geo = city_geo.get(city, {"latitude": "", "longitude": ""})
        rec["latitude"] = geo["latitude"]
        rec["longitude"] = geo["longitude"]
        rec["name"] = rec.get("name", "").strip()
        rec["date"] = rec.get("date", "").strip()
        rec["cause"] = rec.get("cause", "").strip()
        rec["id"] = rec.get("id", "").strip()
        cols = ["id", "name", "city", "latitude", "longitude", "date", "cause"]
        vals = ", ".join(f"'{escape(rec.get(c, ''))}'" for c in cols)
        sql_lines.append(f"INSERT INTO deaths ({', '.join(cols)}) VALUES ({vals});")
    
    with open("death_insert_sql", "w") as f:
        f.write("\n".join(sql_lines))
    return python_task

@op
def staging_pipeline_create_power_plants_table(upstream_0, upstream_1):
    input_sql_file = "create_power_plant_table_sql"
    output_table = "power_plants_table"
    with open(input_sql_file, "r") as f:
        sql_query = f.read()
    return "staging_pipeline_create_power_plants_table"

@op
def staging_pipeline_death_emptiness_check(upstream_0):
    death_check_token = {"is_empty": not bool(death_insert_sql), "status": "failed" if not death_insert_sql else "passed"}
    return python_task

@op
def staging_pipeline_create_plant_persist_sql_query(upstream_0):
    import pandas as pd
    
    df_thermal = pd.read_csv(inputs['thermal_plants_clean_csv'])
    df_nuclear = pd.read_csv(inputs['nuclear_clean_datas_csv'])
    df_plants = pd.concat([df_thermal, df_nuclear], ignore_index=True)
    
    sql_lines = []
    for _, row in df_plants.iterrows():
        cols = ', '.join(df_plants.columns)
        vals = ', '.join(f"'{str(v).replace("'", "''")}'" for v in row)
        sql_lines.append(f"INSERT INTO plants ({cols}) VALUES ({vals});")
    
    with open(outputs['plant_insert_sql'], 'w') as f:
        f.write('\n'.join(sql_lines))
    return python_task

@op
def staging_pipeline_store_deaths_in_postgres(upstream_0):
    import pathlib
    
    sql_file_path = pathlib.Path(integrations["conn_filesystem"]["base_path"]) / "death_insert.sql"
    sql_content = sql_file_path.read_text(encoding="utf-8")
    
    postgres_conn = connections["conn_postgres"]
    cursor = postgres_conn.cursor()
    cursor.execute(sql_content)
    postgres_conn.commit()
    cursor.close()
    return "staging_pipeline_store_deaths_in_postgres"

@op
def staging_pipeline_store_plants_in_postgres(upstream_0):
    input_sql = "plant_insert_sql"
    output_table = "power_plants_table"
    sql_path = f"dags/{input_sql}.sql"
    return "staging_pipeline_store_plants_in_postgres"

@op
def staging_pipeline_clean_tmp_death_files(upstream_0):
    cleaned_death_state = {
        "status": "cleaned",
        "source_redis_key": death_raw_redis_key,
        "sql_template": death_insert_sql
    }
    return python_task

@op
def staging_pipeline_staging_end(upstream_0, upstream_1, upstream_2):
    staging_end_token = {"status": "completed"}
    return python_task

@job
def global_dag():
    start_global_result = start_global()
    ingestion_pipeline_result = ingestion_pipeline(start_global_result)
    ingestion_pipeline_get_city_code_geo_result = ingestion_pipeline_get_city_code_geo(ingestion_pipeline_result)
    ingestion_pipeline_get_death_resource_list_result = ingestion_pipeline_get_death_resource_list(ingestion_pipeline_result)
    ingestion_pipeline_get_nuclear_json_result = ingestion_pipeline_get_nuclear_json(ingestion_pipeline_result)
    ingestion_pipeline_get_thermal_json_result = ingestion_pipeline_get_thermal_json(ingestion_pipeline_result)
    staging_pipeline_result = staging_pipeline(ingestion_pipeline_result)
    ingestion_pipeline_get_death_resources_result = ingestion_pipeline_get_death_resources(ingestion_pipeline_get_death_resource_list_result)
    ingestion_pipeline_get_nuclear_data_result = ingestion_pipeline_get_nuclear_data(ingestion_pipeline_get_nuclear_json_result)
    ingestion_pipeline_get_thermal_data_result = ingestion_pipeline_get_thermal_data(ingestion_pipeline_get_thermal_json_result)
    end_global_result = end_global(staging_pipeline_result)
    staging_pipeline_create_death_table_result = staging_pipeline_create_death_table(staging_pipeline_result)
    staging_pipeline_import_nuclear_clean_data_result = staging_pipeline_import_nuclear_clean_data(staging_pipeline_result)
    ingestion_pipeline_end_result = ingestion_pipeline_end(ingestion_pipeline_get_city_code_geo_result, ingestion_pipeline_get_death_resources_result, ingestion_pipeline_get_nuclear_data_result, ingestion_pipeline_get_thermal_data_result)
    staging_pipeline_load_data_from_ingestion_result = staging_pipeline_load_data_from_ingestion(staging_pipeline_create_death_table_result)
    staging_pipeline_import_thermal_clean_data_result = staging_pipeline_import_thermal_clean_data(staging_pipeline_result, staging_pipeline_import_nuclear_clean_data_result)
    staging_pipeline_cleanse_death_data_result = staging_pipeline_cleanse_death_data(staging_pipeline_load_data_from_ingestion_result)
    staging_pipeline_create_power_plants_table_result = staging_pipeline_create_power_plants_table(staging_pipeline_result, staging_pipeline_import_thermal_clean_data_result)
    staging_pipeline_death_emptiness_check_result = staging_pipeline_death_emptiness_check(staging_pipeline_cleanse_death_data_result)
    staging_pipeline_create_plant_persist_sql_query_result = staging_pipeline_create_plant_persist_sql_query(staging_pipeline_create_power_plants_table_result)
    staging_pipeline_store_deaths_in_postgres_result = staging_pipeline_store_deaths_in_postgres(staging_pipeline_death_emptiness_check_result)
    staging_pipeline_store_plants_in_postgres_result = staging_pipeline_store_plants_in_postgres(staging_pipeline_create_plant_persist_sql_query_result)
    staging_pipeline_clean_tmp_death_files_result = staging_pipeline_clean_tmp_death_files(staging_pipeline_store_deaths_in_postgres_result)
    staging_pipeline_staging_end_result = staging_pipeline_staging_end(staging_pipeline_death_emptiness_check_result, staging_pipeline_store_plants_in_postgres_result, staging_pipeline_clean_tmp_death_files_result)