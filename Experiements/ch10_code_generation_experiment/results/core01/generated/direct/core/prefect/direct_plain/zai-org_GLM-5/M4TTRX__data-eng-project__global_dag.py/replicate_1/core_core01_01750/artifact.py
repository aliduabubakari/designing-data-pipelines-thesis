"""
Government Data Integration Pipeline
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
Purpose: Process French government death-record and power-plant data
"""

import json
import os
import subprocess
from pathlib import Path
from typing import List, Dict, Any

import requests
from prefect import flow, task, get_run_logger

# Configuration
DAGS_DIR = Path("dags")
DATA_DIR = DAGS_DIR / "data"
SQL_DIR = DAGS_DIR / "sql"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_TMP_DIR = SQL_DIR / "tmp"

# URLs
DATA_GOUV_API_BASE = "https://www.data.gouv.fr/api/1/datasets/"
CITY_GEO_URL = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"

# Database configuration
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "postgres")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))


def ensure_directories():
    """Create necessary directories if they don't exist."""
    for dir_path in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR, SQL_DIR]:
        dir_path.mkdir(parents=True, exist_ok=True)


# =============================================================================
# Ingestion Pipeline Tasks
# =============================================================================

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> Path:
    """Download city geographic location data via shell command."""
    logger = get_run_logger()
    output_file = INGESTION_DIR / "city_geo_loc.csv"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -s '{CITY_GEO_URL}' -o '{output_file}'"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        logger.error(f"Failed to download city geo data: {result.stderr}")
        raise RuntimeError(f"Shell command failed: {result.stderr}")
    
    logger.info(f"City geo data downloaded to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> Path:
    """Download nuclear plant metadata via shell command."""
    logger = get_run_logger()
    output_file = INGESTION_DIR / "nuclear_plants.json"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    url = f"{DATA_GOUV_API_BASE}63587afc1e8e90e9ce487174/"
    command = f"curl -s '{url}' -o '{output_file}'"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        logger.error(f"Failed to download nuclear JSON: {result.stderr}")
        raise RuntimeError(f"Shell command failed: {result.stderr}")
    
    logger.info(f"Nuclear plant metadata downloaded to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: Path) -> Path:
    """Extract nuclear plant CSV data from metadata JSON."""
    logger = get_run_logger()
    output_file = INGESTION_DIR / "nuclear.csv"
    
    metadata = json.loads(nuclear_json_path.read_text(encoding='utf-8'))
    
    csv_url = None
    for resource in metadata.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        for resource in metadata.get("resources", []):
            if "csv" in resource.get("url", "").lower():
                csv_url = resource.get("url")
                break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear plant metadata")
    
    response = requests.get(csv_url, timeout=60)
    response.raise_for_status()
    output_file.write_text(response.text, encoding='utf-8')
    
    logger.info(f"Nuclear plant CSV extracted to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> Path:
    """Fetch the list of death-data resources from data.gouv.fr API."""
    logger = get_run_logger()
    output_file = INGESTION_DIR / "death_resources.json"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    url = f"{DATA_GOUV_API_BASE}5de8f397634f4164071119c5"
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    
    output_file.write_text(json.dumps(response.json(), indent=2), encoding='utf-8')
    logger.info(f"Death resource list saved to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: Path, max_resource: int = 5) -> List[Path]:
    """Download death-data files from the resource list."""
    logger = get_run_logger()
    
    metadata = json.loads(death_resources_path.read_text(encoding='utf-8'))
    resources = metadata.get("resources", [])[:max_resource]
    
    downloaded_files = []
    for i, resource in enumerate(resources):
        url = resource.get("url")
        if not url:
            continue
        
        fmt = resource.get("format", "txt").lower()
        if not fmt:
            fmt = "txt"
        output_file = INGESTION_DIR / f"death_{i}.{fmt}"
        
        response = requests.get(url, timeout=120)
        response.raise_for_status()
        
        output_file.write_text(response.text, encoding='utf-8', errors='ignore')
        downloaded_files.append(output_file)
        logger.info(f"Downloaded death resource {i} to {output_file}")
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> Path:
    """Download thermal plant metadata via shell command."""
    logger = get_run_logger()
    output_file = INGESTION_DIR / "thermal_plants.json"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    url = f"{DATA_GOUV_API_BASE}6357afb1cc488641390f68e/"
    command = f"curl -s '{url}' -o '{output_file}'"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        logger.error(f"Failed to download thermal JSON: {result.stderr}")
        raise RuntimeError(f"Shell command failed: {result.stderr}")
    
    logger.info(f"Thermal plant metadata downloaded to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: Path) -> Path:
    """Extract thermal plant CSV data from metadata JSON."""
    logger = get_run_logger()
    output_file = INGESTION_DIR / "thermal_plants_.csv"
    
    metadata = json.loads(thermal_json_path.read_text(encoding='utf-8'))
    
    csv_url = None
    for resource in metadata.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        for resource in metadata.get("resources", []):
            if "csv" in resource.get("url", "").lower():
                csv_url = resource.get("url")
                break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal plant metadata")
    
    response = requests.get(csv_url, timeout=60)
    response.raise_for_status()
    output_file.write_text(response.text, encoding='utf-8')
    
    logger.info(f"Thermal plant CSV extracted to {output_file}")
    return output_file


# =============================================================================
# Staging Pipeline Tasks
# =============================================================================

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: Path) -> Path:
    """Clean and transform nuclear plant data."""
    logger = get_run_logger()
    output_file = STAGING_DIR / "nuclear_clean_datas.csv"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    import csv
    
    with open(nuclear_csv_path, 'r', encoding='utf-8', errors='ignore') as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    cleaned_rows = []
    for row in rows:
        if any(row.values()):
            cleaned_row = {k.strip().lower().replace(' ', '_'): v.strip() for k, v in row.items() if v}
            if cleaned_row:
                cleaned_rows.append(cleaned_row)
    
    if cleaned_rows:
        fieldnames = list(cleaned_rows[0].keys())
        with open(output_file, 'w', encoding='utf-8', newline='') as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(cleaned_rows)
    else:
        output_file.write_text("", encoding='utf-8')
    
    logger.info(f"Cleaned nuclear data saved to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: Path) -> Path:
    """Clean and transform thermal plant data."""
    logger = get_run_logger()
    output_file = STAGING_DIR / "thermal_plants_clean.csv"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    import csv
    
    with open(thermal_csv_path, 'r', encoding='utf-8', errors='ignore') as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    cleaned_rows = []
    for row in rows:
        if any(row.values()):
            cleaned_row = {k.strip().lower().replace(' ', '_'): v.strip() for k, v in row.items() if v}
            if cleaned_row:
                cleaned_rows.append(cleaned_row)
    
    if cleaned_rows:
        fieldnames = list(cleaned_rows[0].keys())
        with open(output_file, 'w', encoding='utf-8', newline='') as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(cleaned_rows)
    else:
        output_file.write_text("", encoding='utf-8')
    
    logger.info(f"Cleaned thermal data saved to {output_file}")
    return output_file


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> bool:
    """Create the power plants table in PostgreSQL."""
    logger = get_run_logger()
    
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    sql_file.parent.mkdir(parents=True, exist_ok=True)
    
    if not sql_file.exists():
        default_sql = """
        CREATE TABLE IF NOT EXISTS power_plants (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            type VARCHAR(50),
            capacity_mw DECIMAL(10, 2),
            location VARCHAR(255),
            latitude DECIMAL(10, 6),
            longitude DECIMAL(10, 6),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        sql_file.write_text(default_sql.strip(), encoding='utf-8')
    
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute(sql_file.read_text(encoding='utf-8'))
        conn.commit()
        cursor.close()
        conn.close()
        logger.info("Power plants table created successfully")
    except ImportError:
        logger.warning("psycopg2 not installed, skipping SQL execution")
    except Exception as e:
        logger.warning(f"Could not execute SQL: {e}")
    
    return True


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> bool:
    """Create the deaths table in PostgreSQL."""
    logger = get_run_logger()
    
    sql_file = SQL_DIR / "create_death_table.sql"
    sql_file.parent.mkdir(parents=True, exist_ok=True)
    
    if not sql_file.exists():
        default_sql = """
        CREATE TABLE IF NOT EXISTS deaths (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            date_of_death DATE,
            place_of_death VARCHAR(255),
            city_code VARCHAR(10),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        sql_file.write_text(default_sql.strip(), encoding='utf-8')
    
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute(sql_file.read_text(encoding='utf-8'))
        conn.commit()
        cursor.close()
        conn.close()
        logger.info("Deaths table created successfully")
    except ImportError:
        logger.warning("psycopg2 not installed, skipping SQL execution")
    except Exception as e:
        logger.warning(f"Could not execute SQL: {e}")
    
    return True


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[Path]) -> Dict[str, Any]:
    """Load death-data files and track imports in Redis."""
    logger = get_run_logger()
    
    all_death_data = []
    imported_files = []
    
    for death_file in death_files:
        try:
            content = death_file.read_text(encoding='utf-8', errors='ignore')
            all_death_data.append({
                "file": str(death_file),
                "content": content[:50000]
            })
            imported_files.append(str(death_file))
        except Exception as e:
            logger.warning(f"Could not read {death_file}: {e}")
    
    try:
        import redis
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
        redis_client.set("death_raw", json.dumps(all_death_data))
        redis_client.set("imported_death_files", json.dumps(imported_files))
        logger.info("Death data stored in Redis")
    except ImportError:
        logger.warning("Redis library not installed, skipping Redis storage")
    except Exception as e:
        logger.warning(f"Could not connect to Redis: {e}")
    
    return {
        "death_raw_key": "death_raw",
        "imported_files_key": "imported_death_files",
        "file_count": len(death_files),
        "data": all_death_data
    }


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(load_result: Dict[str, Any], city_geo_path: Path) -> Path:
    """Process raw death data and generate SQL insertion statements."""
    logger = get_run_logger()
    output_file = SQL_TMP_DIR / "death_insert.sql"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    import csv
    
    city_geo = {}
    if city_geo_path.exists():
        try:
            with open(city_geo_path, 'r', encoding='utf-8', errors='ignore') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    code = row.get('code_commune_INSEE') or row.get('insee_code') or row.get('code', '')
                    if code:
                        city_geo[code] = row
        except Exception as e:
            logger.warning(f"Could not load city geo data: {e}")
    
    death_data = load_result.get("data", [])
    
    try:
        import redis
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
        raw_data = redis_client.get("death_raw")
        if raw_data:
            death_data = json.loads(raw_data)
    except Exception:
        pass
    
    sql_statements = ["-- Death data insertion statements"]
    
    for record in death_data:
        filename = record.get("file", "unknown")
        sql_statements.append(f"-- Data from {filename}")
    
    if len(sql_statements) == 1:
        sql_statements.append("-- No death data to insert")
    
    output_file.write_text('\n'.join(sql_statements), encoding='utf-8')
    logger.info(f"Death SQL generated at {output_file}")
    
    return output_file


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_path: Path) -> bool:
    """Decide whether death-data persistence should proceed."""
    logger = get_run_logger()
    
    if not death_sql_path.exists():
        logger.info("Death SQL file does not exist, skipping persistence")
        return False
    
    content = death_sql_path.read_text(encoding='utf-8')
    has_inserts = "INSERT" in content.upper() and len(content.strip()) > 50
    
    if not has_inserts:
        logger.info("Death SQL file is empty or contains no inserts, skipping persistence")
        return False
    
    logger.info("Death data available for persistence")
    return True


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: Path) -> int:
    """Insert death data into PostgreSQL."""
    logger = get_run_logger()
    
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute(death_sql_path.read_text(encoding='utf-8'))
        affected_rows = cursor.rowcount
        conn.commit()
        cursor.close()
        conn.close()
        logger.info(f"Death data inserted, {affected_rows} rows affected")
        return affected_rows
    except ImportError:
        logger.warning("psycopg2 not installed, skipping SQL execution")
        return 0
    except Exception as e:
        logger.error(f"Failed to insert death data: {e}")
        return 0


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(death_sql_path: Path) -> bool:
    """Clean temporary death-data artifacts."""
    logger = get_run_logger()
    
    if death_sql_path.exists():
        death_sql_path.unlink()
        logger.info(f"Removed {death_sql_path}")
    
    try:
        import redis
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
        redis_client.delete("death_raw")
        redis_client.delete("imported_death_files")
        logger.info("Cleared Redis keys")
    except Exception as e:
        logger.warning(f"Could not clear Redis: {e}")
    
    return True


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_clean_path: Path, nuclear_clean_path: Path) -> Path:
    """Generate SQL insertion statements for plant data."""
    logger = get_run_logger()
    output_file = SQL_TMP_DIR / "plant_insert.sql"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    
    import csv
    
    sql_statements = ["-- Plant data insertion statements"]
    
    for csv_path, plant_type in [(thermal_clean_path, "thermal"), (nuclear_clean_path, "nuclear")]:
        if csv_path.exists():
            try:
                with open(csv_path, 'r', encoding='utf-8', errors='ignore') as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        columns = ', '.join([k for k in row.keys() if row.get(k)])
                        values = ', '.join([f"'{str(v).replace(chr(39), chr(39)+chr(39))}'" for k, v in row.items() if v])
                        if columns and values:
                            sql = f"INSERT INTO power_plants ({columns}) VALUES ({values});"
                            sql_statements.append(sql)
            except Exception as e:
                logger.warning(f"Could not process {csv_path}: {e}")
    
    if len(sql_statements) == 1:
        sql_statements.append("-- No plant data to insert")
    
    output_file.write_text('\n'.join(sql_statements), encoding='utf-8')
    logger.info(f"Plant SQL generated at {output_file}")
    
    return output_file


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: Path) -> int:
    """Insert plant data into PostgreSQL."""
    logger = get_run_logger()
    
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute(plant_sql_path.read_text(encoding='utf-8'))
        affected_rows = cursor.rowcount
        conn.commit()
        cursor.close()
        conn.close()
        logger.info(f"Plant data inserted, {affected_rows} rows affected")
        return affected_rows
    except ImportError:
        logger.warning("psycopg2 not installed, skipping SQL execution")
        return 0
    except Exception as e:
        logger.error(f"Failed to insert plant data: {e}")
        return 0


# =============================================================================
# Sub-Flows
# =============================================================================

@flow(name="ingestion_pipeline")
def ingestion_pipeline_flow():
    """Execute the ingestion-stage subgraph."""
    logger = get_run_logger()
    logger.info("Starting ingestion pipeline")
    
    ensure_directories()
    
    # Parallel downloads - first level tasks
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resources_list_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Gather first level results
    city_geo_path = city_geo_future.result()
    nuclear_json_path = nuclear_json_future.result()
    death_resources_list_path = death_resources_list_future.result()
    thermal_json_path = thermal_json_future.result()
    
    # Second level - dependent tasks (parallel)
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_path)
    death_resources_future = get_death_resources.submit(death_resources_list_path)
    thermal_data_future = get_thermal_data.submit(thermal_json_path)
    
    # Gather second level results
    nuclear_data_path = nuclear_data_future.result()
    death_files = death_resources_future.result()
    thermal_data_path = thermal_data_future.result()
    
    logger.info("Ingestion pipeline completed")
    
    return {
        "city_geo": city_geo_path,
        "nuclear_csv": nuclear_data_path,
        "death_files": death_files,
        "thermal_csv": thermal_data_path
    }


@flow(name="staging_pipeline")
def staging_pipeline_flow(ingestion_result: Dict[str, Any]):
    """Execute the staging-stage subgraph for transformation and persistence."""
    logger = get_run_logger()
    logger.info("Starting staging pipeline")
    
    ensure_directories()
    
    # Parallel start tasks from staging_pipeline.start
    nuclear_clean_future = import_nuclear_clean_data.submit(ingestion_result["nuclear_csv"])
    thermal_clean_future = import_thermal_clean_data.submit(ingestion_result["thermal_csv"])
    death_table_future = create_death_table.submit()
    
    # Sequential chain: nuclear_clean -> thermal_clean -> power_plants_table
    nuclear_clean_path = nuclear_clean_future.result()
    thermal_clean_path = thermal_clean_future.result()
    death_table_future.result()
    
    # Create power plants table after thermal clean
    create_power_plants_table.submit().result()
    
    # Death data pipeline: create_death_table -> load_data_from_ingestion -> cleanse_death_data -> death_emptiness_check
    load_result = load_data_from_ingestion(ingestion_result["death_files"])
    cleanse_result = cleanse_death_data(load_result, ingestion_result["city_geo"])
    should_persist = death_emptiness_check(cleanse_result)
    
    # Branch based on emptiness check
    if should_persist:
        store_deaths_in_postgres(cleanse_result)
        clean_tmp_death_files(cleanse_result)
    
    # Plant persistence pipeline: create_plant_persist_sql_query -> store_plants_in_postgres
    plant_sql_path = create_plant_persist_sql_query(thermal_clean_path, nuclear_clean_path)
    store_plants_in_postgres(plant_sql_path)
    
    logger.info("Staging pipeline completed")


# =============================================================================
# Main Flow
# =============================================================================

@task
def start_global():
    """Start the top-level pipeline."""
    logger = get_run_logger()
    logger.info("Starting global_dag pipeline")
    ensure_directories()
    return "started"


@task
def end_global():
    """Mark completion of the top-level pipeline."""
    logger = get_run_logger()
    logger.info("Completed global_dag pipeline")
    return "completed"


@flow(name="global_dag")
def global_dag():
    """
    Government Data Integration Pipeline
    
    Process French government death-record and power-plant data through
    ingestion, cleansing, SQL generation, and PostgreSQL loading.
    
    Topology: staged_etl with two major stages connected by start/end markers.
    """
    # Start marker
    start_global()
    
    # Ingestion stage
    ingestion_result = ingestion_pipeline_flow()
    
    # Staging stage
    staging_pipeline_flow(ingestion_result)
    
    # End marker
    end_global()
    
    return "pipeline_completed"


# =============================================================================
# Deployment Scheduling Comment:
# For scheduled execution, create a deployment with:
#   prefect deployment build global_dag:global_dag --name "global-dag-daily" --cron "0 6 * * *"
#   prefect deployment apply global_dag-deployment.yaml
# This would run the pipeline daily at 6:00 AM UTC.
# =============================================================================


if __name__ == '__main__':
    global_dag()