import json
import os
import subprocess
import time
from pathlib import Path
from typing import List, Dict, Any

import pandas as pd
import requests
import redis
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector
from prefect.blocks.system import Secret
from prefect.task_runners import ConcurrentTaskRunner


@task(retries=1, retry_delay_seconds=10)
def start_global() -> str:
    """Start the top-level pipeline."""
    return "start_token"


@task(retries=1, retry_delay_seconds=10)
def end_global() -> None:
    """Mark completion of the top-level pipeline."""
    print("Global pipeline completed")


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> Path:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = Path("dags/data/ingestion/city_geo_loc.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -L -o {output_path} {url}"
    subprocess.run(command, shell=True, check=True)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> Path:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = Path("dags/data/ingestion/nuclear_plants.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -L -o {output_path} {url}"
    subprocess.run(command, shell=True, check=True)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: Path) -> Path:
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format') == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    
    output_path = Path("dags/data/ingestion/nuclear.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> Path:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = Path("dags/data/ingestion/death_resources.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: Path, max_resource: int = 5) -> List[Path]:
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        data = json.load(f)
    
    output_files = []
    resources = data.get('resources', [])[:max_resource]
    
    for i, resource in enumerate(resources):
        if resource.get('format') == 'txt':
            url = resource.get('url')
            if url:
                output_path = Path(f"dags/data/ingestion/death_{i}.txt")
                output_path.parent.mkdir(parents=True, exist_ok=True)
                
                response = requests.get(url)
                response.raise_for_status()
                
                with open(output_path, 'wb') as f:
                    f.write(response.content)
                
                output_files.append(output_path)
    
    return output_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> Path:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = Path("dags/data/ingestion/thermal_plants.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -L -o {output_path} {url}"
    subprocess.run(command, shell=True, check=True)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: Path) -> Path:
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format') == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    
    output_path = Path("dags/data/ingestion/thermal_plants_.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: Path) -> Path:
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(nuclear_csv_path)
    
    output_path = Path("dags/data/staging/nuclear_clean_datas.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    df.to_csv(output_path, index=False)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: Path) -> Path:
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    
    output_path = Path("dags/data/staging/thermal_plants_clean.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    df.to_csv(output_path, index=False)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> None:
    """Create the power plants table."""
    sql_path = Path("dags/sql/create_power_plant_table.sql")
    sql_path.parent.mkdir(parents=True, exist_ok=True)
    
    if not sql_path.exists():
        sql_content = """
        CREATE TABLE IF NOT EXISTS power_plants (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            type VARCHAR(50),
            capacity FLOAT,
            location VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        sql_path.write_text(sql_content)
    
    with SqlAlchemyConnector.load("postgres_default") as database:
        with database.get_connection() as conn:
            with open(sql_path, 'r') as f:
                sql = f.read()
            conn.execute(sql)
            conn.commit()


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> None:
    """Create the deaths table."""
    sql_path = Path("dags/sql/create_death_table.sql")
    sql_path.parent.mkdir(parents=True, exist_ok=True)
    
    if not sql_path.exists():
        sql_content = """
        CREATE TABLE IF NOT EXISTS deaths (
            id SERIAL PRIMARY KEY,
            date DATE,
            city_code VARCHAR(10),
            deaths INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        sql_path.write_text(sql_content)
    
    with SqlAlchemyConnector.load("postgres_default") as database:
        with database.get_connection() as conn:
            with open(sql_path, 'r') as f:
                sql = f.read()
            conn.execute(sql)
            conn.commit()


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[Path]) -> Dict[str, Any]:
    """Load death-data files and track imports in Redis."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    all_data = []
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            all_data.append(content)
            imported_files.append(str(file_path))
    
    redis_client.set('death_raw', json.dumps(all_data))
    redis_client.set('imported_death_files', json.dumps(imported_files))
    
    return {
        'redis_key_death_raw': 'death_raw',
        'redis_key_imported_death_files': 'imported_death_files'
    }


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_keys: Dict[str, Any], city_geo_path: Path) -> Path:
    """Process raw death data and generate SQL insertion statements."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    death_raw = redis_client.get('death_raw')
    if death_raw:
        death_data = json.loads(death_raw)
    else:
        death_data = []
    
    output_path = Path("dags/sql/tmp/death_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    sql_statements = []
    for data_chunk in death_data:
        lines = data_chunk.split('\n')
        for line in lines:
            if line.strip():
                parts = line.split(',')
                if len(parts) >= 3:
                    date_str, city_code, deaths = parts[0], parts[1], parts[2]
                    sql = f"INSERT INTO deaths (date, city_code, deaths) VALUES ('{date_str}', '{city_code}', {deaths});"
                    sql_statements.append(sql)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_path: Path) -> bool:
    """Decide whether death-data persistence should proceed."""
    if not death_sql_path.exists():
        return False
    
    with open(death_sql_path, 'r') as f:
        content = f.read().strip()
    
    return len(content) > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: Path) -> None:
    """Insert death data into PostgreSQL."""
    with SqlAlchemyConnector.load("postgres_default") as database:
        with database.get_connection() as conn:
            with open(death_sql_path, 'r') as f:
                sql = f.read()
            conn.execute(sql)
            conn.commit()


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files() -> None:
    """Clean temporary death-data artifacts."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    redis_client.delete('death_raw')
    redis_client.delete('imported_death_files')
    
    death_sql_path = Path("dags/sql/tmp/death_insert.sql")
    if death_sql_path.exists():
        death_sql_path.unlink()


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(
    thermal_clean_path: Path,
    nuclear_clean_path: Path
) -> Path:
    """Generate SQL insertion statements for plant data."""
    output_path = Path("dags/sql/tmp/plant_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    sql_statements = []
    
    if thermal_clean_path.exists():
        df_thermal = pd.read_csv(thermal_clean_path)
        for _, row in df_thermal.iterrows():
            sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', '')}', 'thermal', {row.get('capacity', 0)}, '{row.get('location', '')}');"
            sql_statements.append(sql)
    
    if nuclear_clean_path.exists():
        df_nuclear = pd.read_csv(nuclear_clean_path)
        for _, row in df_nuclear.iterrows():
            sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', '')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('location', '')}');"
            sql_statements.append(sql)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: Path) -> None:
    """Insert plant data into PostgreSQL."""
    with SqlAlchemyConnector.load("postgres_default") as database:
        with database.get_connection() as conn:
            with open(plant_sql_path, 'r') as f:
                sql = f.read()
            conn.execute(sql)
            conn.commit()


@flow(name="ingestion_pipeline", task_runner=ConcurrentTaskRunner())
def ingestion_pipeline() -> Dict[str, Any]:
    """Execute the ingestion-stage subgraph."""
    city_geo = get_city_code_geo.submit()
    nuclear_json = get_nuclear_json.submit()
    death_resource_list = get_death_resource_list.submit()
    thermal_json = get_thermal_json.submit()
    
    nuclear_data = get_nuclear_data.submit(nuclear_json)
    death_resources = get_death_resources.submit(death_resource_list)
    thermal_data = get_thermal_data.submit(thermal_json)
    
    nuclear_data_result = nuclear_data.result()
    death_resources_result = death_resources.result()
    thermal_data_result = thermal_data.result()
    city_geo_result = city_geo.result()
    
    return {
        'city_geo': city_geo_result,
        'nuclear_data': nuclear_data_result,
        'death_resources': death_resources_result,
        'thermal_data': thermal_data_result
    }


@flow(name="staging_pipeline", task_runner=ConcurrentTaskRunner())
def staging_pipeline(ingestion_results: Dict[str, Any]) -> None:
    """Execute the staging-stage subgraph for transformation and persistence."""
    nuclear_clean = import_nuclear_clean_data.submit(ingestion_results['nuclear_data'])
    thermal_clean = import_thermal_clean_data.submit(ingestion_results['thermal_data'])
    create_power_table = create_power_plants_table.submit()
    create_death_table_task = create_death_table.submit()
    
    thermal_clean_result = thermal_clean.result()
    nuclear_clean_result = nuclear_clean.result()
    
    load_data = load_data_from_ingestion.submit(ingestion_results['death_resources'])
    load_data_result = load_data.result()
    
    cleanse_data = cleanse_death_data.submit(load_data_result, ingestion_results['city_geo'])
    cleanse_data_result = cleanse_data.result()
    
    emptiness_check = death_emptiness_check.submit(cleanse_data_result)
    emptiness_check_result = emptiness_check.result()
    
    if emptiness_check_result:
        store_deaths = store_deaths_in_postgres.submit(cleanse_data_result)
        store_deaths.result()
        clean_tmp_death_files.submit()
    
    create_plant_sql = create_plant_persist_sql_query.submit(
        thermal_clean_result,
        nuclear_clean_result
    )
    plant_sql_path = create_plant_sql.result()
    
    store_plants_in_postgres.submit(plant_sql_path)


@flow(name="global_dag")
def global_dag():
    """Process French government death-record and power-plant data."""
    # Schedule type: manual
    # Deployment scheduling would be configured via Prefect deployment
    
    start_token = start_global()
    
    ingestion_results = ingestion_pipeline()
    
    staging_pipeline(ingestion_results)
    
    end_global()


if __name__ == "__main__":
    global_dag()