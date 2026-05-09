import os
import json
import subprocess
import requests
import pandas as pd
import redis
from dagster import op, job, graph, In, Out, Nothing
from sqlalchemy import create_engine

# Minimal resource/config stubs
POSTGRES_CONN_STRING = "postgresql://user:pass@localhost:5432/postgres"
REDIS_CONN = redis.Redis(host='localhost', port=6379, db=0)

@op(out=Out(Nothing))
def start_global():
    """Start the top-level pipeline."""
    pass

@op(out=Out(Nothing))
def end_global():
    """Mark completion of the top-level pipeline."""
    pass

@op(out=Out(Nothing))
def ingestion_pipeline_start():
    """Start the ingestion stage."""
    pass

@op(out=Out(Nothing))
def ingestion_pipeline_end():
    """End the ingestion stage."""
    pass

@op(out=Out(Nothing))
def staging_pipeline_start():
    """Start the staging stage."""
    pass

@op(out=Out(Nothing))
def staging_pipeline_end():
    """End the staging stage."""
    pass

@op
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    return output_path

@op
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    return output_path

@op
def get_nuclear_data(get_nuclear_json):
    """Extract nuclear plant CSV data from metadata."""
    with open(get_nuclear_json, 'r') as f:
        data = json.load(f)
    csv_url = data['resources'][0]['url']  # Assuming first resource is CSV
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, csv_url], check=True)
    return output_path

@op
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(data, f)
    return output_path

@op
def get_death_resources(get_death_resource_list):
    """Download death-data files from the resource list."""
    with open(get_death_resource_list, 'r') as f:
        data = json.load(f)
    max_resource = 5
    output_files = []
    for resource in data['resources'][:max_resource]:
        url = resource['url']
        filename = url.split('/')[-1]
        output_path = f"dags/data/ingestion/death_{filename}.txt"
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        subprocess.run(["curl", "-o", output_path, url], check=True)
        output_files.append(output_path)
    return output_files

@op
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    return output_path

@op
def get_thermal_data(get_thermal_json):
    """Extract thermal plant CSV data from metadata."""
    with open(get_thermal_json, 'r') as f:
        data = json.load(f)
    csv_url = data['resources'][0]['url']  # Assuming first resource is CSV
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, csv_url], check=True)
    return output_path

@op
def import_nuclear_clean_data(get_nuclear_data):
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(get_nuclear_data)
    # Add cleaning logic here
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path

@op
def import_thermal_clean_data(get_thermal_data):
    """Clean and transform thermal plant data."""
    df = pd.read_csv(get_thermal_data)
    # Add cleaning logic here
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path

@op
def create_power_plants_table():
    """Create the power plants table."""
    engine = create_engine(POSTGRES_CONN_STRING)
    with open("dags/sql/create_power_plant_table.sql", 'r') as f:
        sql = f.read()
    with engine.connect() as conn:
        conn.execute(sql)
    return "power_plants"

@op
def create_death_table():
    """Create the deaths table."""
    engine = create_engine(POSTGRES_CONN_STRING)
    with open("dags/sql/create_death_table.sql", 'r') as f:
        sql = f.read()
    with engine.connect() as conn:
        conn.execute(sql)
    return "deaths"

@op
def load_data_from_ingestion(get_death_resources):
    """Load death-data files and track imports in Redis."""
    for file_path in get_death_resources:
        with open(file_path, 'r') as f:
            content = f.read()
        REDIS_CONN.rpush('death_raw', content)
        REDIS_CONN.sadd('imported_death_files', file_path)
    return get_death_resources

@op
def cleanse_death_data(load_data_from_ingestion, get_city_code_geo):
    """Process raw death data and generate SQL insertion statements."""
    raw_data = REDIS_CONN.lrange('death_raw', 0, -1)
    city_geo_df = pd.read_csv(get_city_code_geo)
    # Add cleansing logic here
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write("-- Generated SQL for death data insertion\n")
    return output_path

@op(out={"proceed": Out(bool), "skip": Out(bool)})
def death_emptiness_check(cleanse_death_data):
    """Decide whether death-data persistence should proceed."""
    with open(cleanse_death_data, 'r') as f:
        content = f.read()
    is_empty = len(content.strip()) == 0
    return not is_empty, is_empty

@op
def store_deaths_in_postgres(cleanse_death_data):
    """Insert death data into PostgreSQL."""
    engine = create_engine(POSTGRES_CONN_STRING)
    with open(cleanse_death_data, 'r') as f:
        sql = f.read()
    with engine.connect() as conn:
        conn.execute(sql)
    return "deaths"

@op
def clean_tmp_death_files(cleanse_death_data, load_data_from_ingestion):
    """Clean temporary death-data artifacts."""
    REDIS_CONN.delete('death_raw')
    os.remove(cleanse_death_data)
    for file_path in load_data_from_ingestion:
        os.remove(file_path)
    return "cleaned"

@op
def create_plant_persist_sql_query(import_nuclear_clean_data, import_thermal_clean_data):
    """Generate SQL insertion statements for plant data."""
    nuclear_df = pd.read_csv(import_nuclear_clean_data)
    thermal_df = pd.read_csv(import_thermal_clean_data)
    combined_df = pd.concat([nuclear_df, thermal_df])
    # Add SQL generation logic here
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    combined_df.to_sql('temp_plants', create_engine(POSTGRES_CONN_STRING), if_exists='replace', index=False)
    with open(output_path, 'w') as f:
        f.write("INSERT INTO power_plants SELECT * FROM temp_plants;")
    return output_path

@op
def store_plants_in_postgres(create_plant_persist_sql_query):
    """Insert plant data into PostgreSQL."""
    engine = create_engine(POSTGRES_CONN_STRING)
    with open(create_plant_persist_sql_query, 'r') as f:
        sql = f.read()
    with engine.connect() as conn:
        conn.execute(sql)
    return "power_plants"

@graph
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    ingestion_pipeline_start()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_res_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_res_list)
    thermal_data = get_thermal_data(thermal_json)
    ingestion_pipeline_end()

@graph
def staging_pipeline():
    """Execute the staging-stage subgraph."""
    staging_pipeline_start()
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data()
    plants_table = create_power_plants_table()
    death_table = create_death_table()
    loaded_data = load_data_from_ingestion()
    cleansed_data = cleanse_death_data(loaded_data, death_table)
    proceed, skip = death_emptiness_check(cleansed_data)
    stored_deaths = store_deaths_in_postgres(cleansed_data).alias('store_deaths')
    cleaned_files = clean_tmp_death_files(cleansed_data, loaded_data).alias('clean_files')
    plant_sql = create_plant_persist_sql_query(nuclear_clean, thermal_clean)
    stored_plants = store_plants_in_postgres(plant_sql)
    staging_pipeline_end()

@job
def global_dag():
    """Government Data Integration Pipeline"""
    start = start_global()
    ingestion = ingestion_pipeline()
    staging = staging_pipeline()
    end = end_global()
    start >> ingestion >> staging >> end

if __name__ == "__main__":
    global_dag.execute_in_process()