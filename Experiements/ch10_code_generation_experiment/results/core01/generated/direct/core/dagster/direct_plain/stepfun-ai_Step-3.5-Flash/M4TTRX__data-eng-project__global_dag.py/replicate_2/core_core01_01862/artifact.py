import os
import json
import subprocess
import requests
from pathlib import Path
from dagster import (
    op, graph, job, 
    resource, 
    In, Out, 
    DynamicOut, DynamicOutput,
    MetadataValue, 
    AssetMaterialization,
    Field, String, 
    execute_in_process,
    Output, Failure
)
from dagster._seven import get_system_temp_directory

# ==================== RESOURCES ====================

@resource(config_schema={
    "host": Field(String, default_value="localhost"),
    "port": Field(String, default_value="5432"),
    "database": Field(String, default_value="postgres"),
    "user": Field(String, default_value="postgres"),
    "password": Field(String, default_value="postgres")
})
def postgres_resource(init_context):
    """Minimal PostgreSQL connection resource stub."""
    import psycopg2
    conn = psycopg2.connect(
        host=init_context.resource_config["host"],
        port=init_context.resource_config["port"],
        database=init_context.resource_config["database"],
        user=init_context.resource_config["user"],
        password=init_context.resource_config["password"]
    )
    yield conn
    conn.close()

@resource(config_schema={
    "host": Field(String, default_value="localhost"),
    "port": Field(String, default_value="6379"),
    "db": Field(String, default_value="0")
})
def redis_resource(init_context):
    """Minimal Redis connection resource stub."""
    import redis
    r = redis.Redis(
        host=init_context.resource_config["host"],
        port=init_context.resource_config["port"],
        db=init_context.resource_config["db"]
    )
    yield r
    r.close()

# ==================== GLOBAL OPS ====================

@op
def start_global():
    """Top-level pipeline start marker."""
    return "global_start_token"

@op
def end_global(staging_output):
    """Top-level pipeline end marker."""
    return f"global_complete_{staging_output}"

# ==================== INGESTION PIPELINE OPS ====================

@op
def ingestion_pipeline_start(start_token):
    """Ingestion stage start marker."""
    return f"ingestion_start_{start_token}"

@op(required_resource_keys={"postgres"})
def get_city_code_geo(start_token):
    """Download city geographic location data via shell command."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "city_geo_loc.csv"
    
    try:
        subprocess.run(["curl", "-sSL", "-o", str(output_path), url], check=True)
        return str(output_path)
    except subprocess.CalledProcessError as e:
        raise Failure(f"Failed to download city geo data: {e}")

@op(required_resource_keys={"postgres"})
def get_nuclear_json(start_token):
    """Download nuclear plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_plants.json"
    
    try:
        subprocess.run(["curl", "-sSL", "-o", str(output_path), url], check=True)
        return str(output_path)
    except subprocess.CalledProcessError as e:
        raise Failure(f"Failed to download nuclear metadata: {e}")

@op(required_resource_keys={"postgres"})
def get_nuclear_data(nuclear_json_path):
    """Extract nuclear plant CSV data from metadata."""
    output_dir = Path("dags/data/ingestion")
    output_path = output_dir / "nuclear.csv"
    
    try:
        with open(nuclear_json_path, 'r') as f:
            metadata = json.load(f)
        
        # Extract CSV download URL from metadata (simplified)
        csv_url = None
        for resource in metadata.get("resources", []):
            if resource.get("format", "").lower() == "csv":
                csv_url = resource["url"]
                break
        
        if not csv_url:
            raise Failure("No CSV resource found in nuclear metadata")
        
        subprocess.run(["curl", "-sSL", "-o", str(output_path), csv_url], check=True)
        return str(output_path)
    except (json.JSONDecodeError, KeyError, subprocess.CalledProcessError) as e:
        raise Failure(f"Failed to extract nuclear data: {e}")

@op(required_resource_keys={"postgres"})
def get_death_resource_list(start_token):
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "death_resources.json"
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f, indent=2)
        return str(output_path)
    except requests.RequestException as e:
        raise Failure(f"Failed to fetch death resource list: {e}")

@op(required_resource_keys={"postgres"})
def get_death_resources(death_resources_path, max_resource=5):
    """Download death-data files from the resource list."""
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    
    try:
        with open(death_resources_path, 'r') as f:
            resources = json.load(f).get("resources", [])
        
        downloaded_files = []
        for i, resource in enumerate(resources[:max_resource]):
            if resource.get("format", "").lower() in ["txt", "csv"]:
                file_url = resource["url"]
                file_name = f"death_{i}.txt"
                output_path = output_dir / file_name
                subprocess.run(["curl", "-sSL", "-o", str(output_path), file_url], check=True)
                downloaded_files.append(str(output_path))
        
        return downloaded_files
    except (json.JSONDecodeError, KeyError, subprocess.CalledProcessError) as e:
        raise Failure(f"Failed to download death resources: {e}")

@op(required_resource_keys={"postgres"})
def get_thermal_json(start_token):
    """Download thermal plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "thermal_plants.json"
    
    try:
        subprocess.run(["curl", "-sSL", "-o", str(output_path), url], check=True)
        return str(output_path)
    except subprocess.CalledProcessError as e:
        raise Failure(f"Failed to download thermal metadata: {e}")

@op(required_resource_keys={"postgres"})
def get_thermal_data(thermal_json_path):
    """Extract thermal plant CSV data from metadata."""
    output_dir = Path("dags/data/ingestion")
    output_path = output_dir / "thermal_plants_.csv"
    
    try:
        with open(thermal_json_path, 'r') as f:
            metadata = json.load(f)
        
        csv_url = None
        for resource in metadata.get("resources", []):
            if resource.get("format", "").lower() == "csv":
                csv_url = resource["url"]
                break
        
        if not csv_url:
            raise Failure("No CSV resource found in thermal metadata")
        
        subprocess.run(["curl", "-sSL", "-o", str(output_path), csv_url], check=True)
        return str(output_path)
    except (json.JSONDecodeError, KeyError, subprocess.CalledProcessError) as e:
        raise Failure(f"Failed to extract thermal data: {e}")

@op
def ingestion_pipeline_end(*ingestion_outputs):
    """Ingestion stage end marker."""
    return "ingestion_complete"

# ==================== STAGING PIPELINE OPS ====================

@op(required_resource_keys={"postgres"})
def staging_pipeline_start(ingestion_token):
    """Staging stage start marker."""
    return f"staging_start_{ingestion_token}"

@op(required_resource_keys={"postgres"})
def import_nuclear_clean_data(start_token):
    """Clean and transform nuclear plant data."""
    input_path = Path("dags/data/ingestion/nuclear.csv")
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_clean_datas.csv"
    
    try:
        # Simplified cleaning: just copy with header normalization
        import pandas as pd
        df = pd.read_csv(input_path)
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df.to_csv(output_path, index=False)
        return str(output_path)
    except Exception as e:
        raise Failure(f"Failed to clean nuclear data: {e}")

@op(required_resource_keys={"postgres"})
def import_thermal_clean_data(start_token):
    """Clean and transform thermal plant data."""
    input_path = Path("dags/data/ingestion/thermal_plants_.csv")
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "thermal_plants_clean.csv"
    
    try:
        import pandas as pd
        df = pd.read_csv(input_path)
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df.to_csv(output_path, index=False)
        return str(output_path)
    except Exception as e:
        raise Failure(f"Failed to clean thermal data: {e}")

@op(required_resource_keys={"postgres"})
def create_power_plants_table(start_token):
    """Create the power plants table."""
    sql_dir = Path("dags/sql")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_path = sql_dir / "create_power_plant_table.sql"
    
    sql_content = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity_mw DECIMAL(10,2),
        commission_date DATE,
        region VARCHAR(100)
    );
    """
    with open(sql_path, 'w') as f:
        f.write(sql_content.strip())
    
    return str(sql_path)

@op(required_resource_keys={"postgres"})
def create_death_table(start_token):
    """Create the deaths table."""
    sql_dir = Path("dags/sql")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_path = sql_dir / "create_death_table.sql"
    
    sql_content = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        victim_id VARCHAR(100),
        date_of_death DATE,
        age INT,
        gender CHAR(1),
        location_code VARCHAR(20),
        cause_of_death VARCHAR(255)
    );
    """
    with open(sql_path, 'w') as f:
        f.write(sql_content.strip())
    
    return str(sql_path)

@op(required_resource_keys={"redis"})
def load_data_from_ingestion(create_death_table_token):
    """Load death-data files and track imports in Redis."""
    redis_client = redis_resource()
    ingestion_dir = Path("dags/data/ingestion")
    death_files = list(ingestion_dir.glob("death_*.txt"))
    
    raw_data = []
    for file_path in death_files:
        with open(file_path, 'r') as f:
            for line in f:
                raw_data.append(line.strip())
    
    # Store raw data in Redis
    redis_client.set("death_raw", json.dumps(raw_data))
    redis_client.lpush("imported_death_files", *[str(f) for f in death_files])
    
    return "loaded"

@op(required_resource_keys={"redis"})
def cleanse_death_data(load_token):
    """Process raw death data and generate SQL insertion statements."""
    redis_client = redis_resource()
    city_geo_path = Path("dags/data/ingestion/city_geo_loc.csv")
    
    # Load raw data from Redis
    raw_data_json = redis_client.get("death_raw")
    if not raw_data_json:
        raise Failure("No raw death data found in Redis")
    raw_data = json.loads(raw_data_json)
    
    # Load city geo lookup
    city_lookup = {}
    with open(city_geo_path, 'r') as f:
        next(f)  # skip header
        for line in f:
            parts = line.strip().split(",")
            if len(parts) >= 2:
                city_lookup[parts[0]] = parts[1]
    
    # Generate SQL
    sql_dir = Path("dags/sql/tmp")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_path = sql_dir / "death_insert.sql"
    
    with open(sql_path, 'w') as f:
        f.write("BEGIN;\n")
        for record in raw_data:
            fields = record.split(";")
            if len(fields) >= 5:
                victim_id, date_str, age, gender, location_code = fields[:5]
                cause = fields[5] if len(fields) > 5 else "UNKNOWN"
                region = city_lookup.get(location_code, "UNKNOWN")
                f.write(
                    f"INSERT INTO deaths (victim_id, date_of_death, age, gender, location_code, cause_of_death) "
                    f"VALUES ('{victim_id}', '{date_str}', {age}, '{gender}', '{location_code}', '{cause}');\n"
                )
        f.write("COMMIT;\n")
    
    return str(sql_path)

@op(required_resource_keys={"postgres"})
def death_emptiness_check(sql_path):
    """Decide whether death-data persistence should proceed."""
    with open(sql_path, 'r') as f:
        content = f.read().strip()
    
    # Check if there are actual INSERT statements (beyond BEGIN/COMMIT)
    insert_count = content.upper().count("INSERT INTO")
    if insert_count > 0:
        return "has_data"
    else:
        return "no_data"

@op(required_resource_keys={"postgres"})
def store_deaths_in_postgres(death_check_token, sql_path):
    """Insert death data into PostgreSQL."""
    if death_check_token != "has_data":
        return "skipped"
    
    try:
        import psycopg2
        conn = psycopg2.connect(
            host="localhost", port="5432", database="postgres",
            user="postgres", password="postgres"
        )
        with open(sql_path, 'r') as f:
            sql = f.read()
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        conn.close()
        return "stored"
    except Exception as e:
        raise Failure(f"Failed to store death data: {e}")

@op(required_resource_keys={"redis"})
def clean_tmp_death_files(death_check_token, sql_path):
    """Clean temporary death-data artifacts."""
    if death_check_token != "has_data":
        return "skipped"
    
    redis_client = redis_resource()
    redis_client.delete("death_raw")
    
    # Clean SQL file
    if os.path.exists(sql_path):
        os.remove(sql_path)
    
    return "cleaned"

@op(required_resource_keys={"postgres"})
def create_plant_persist_sql_query(start_token, nuclear_clean_path, thermal_clean_path):
    """Generate SQL insertion statements for plant data."""
    sql_dir = Path("dags/sql/tmp")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_path = sql_dir / "plant_insert.sql"
    
    with open(sql_path, 'w') as f:
        f.write("BEGIN;\n")
        
        # Process nuclear data
        with open(nuclear_clean_path, 'r') as nf:
            header = next(nf).strip().split(",")
            for line in nf:
                fields = line.strip().split(",")
                if len(fields) >= 5:
                    name, plant_type, capacity, commission, region = fields[:5]
                    f.write(
                        f"INSERT INTO power_plants (name, type, capacity_mw, commission_date, region) "
                        f"VALUES ('{name}', '{plant_type}', {capacity}, '{commission}', '{region}');\n"
                    )
        
        # Process thermal data
        with open(thermal_clean_path, 'r') as tf:
            next(tf)  # skip header
            for line in tf:
                fields = line.strip().split(",")
                if len(fields) >= 5:
                    name, plant_type, capacity, commission, region = fields[:5]
                    f.write(
                        f"INSERT INTO power_plants (name, type, capacity_mw, commission_date, region) "
                        f"VALUES ('{name}', '{plant_type}', {capacity}, '{commission}', '{region}');\n"
                    )
        
        f.write("COMMIT;\n")
    
    return str(sql_path)

@op(required_resource_keys={"postgres"})
def store_plants_in_postgres(plant_sql_path):
    """Insert plant data into PostgreSQL."""
    try:
        import psycopg2
        conn = psycopg2.connect(
            host="localhost", port="5432", database="postgres",
            user="postgres", password="postgres"
        )
        with open(plant_sql_path, 'r') as f:
            sql = f.read()
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        conn.close()
        return "stored"
    except Exception as e:
        raise Failure(f"Failed to store plant data: {e}")

@op
def staging_pipeline_end(death_branch_output, plant_output):
    """Staging stage end marker."""
    return f"staging_complete_{death_branch_output}_{plant_output}"

# ==================== GRAPHS ====================

@graph
def ingestion_pipeline(start_token):
    """Ingestion stage subgraph."""
    start = ingestion_pipeline_start(start_token)
    
    city_geo = get_city_code_geo(start)
    nuclear_json = get_nuclear_json(start)
    death_resource_list = get_death_resource_list(start)
    thermal_json = get_thermal_json(start)
    
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resource_list)
    thermal_data = get_thermal_data(thermal_json)
    
    # Fan-in to end
    return ingestion_pipeline_end(city_geo, nuclear_data, death_resources, thermal_data)

@graph
def staging_pipeline(ingestion_token):
    """Staging stage subgraph with conditional death-data persistence."""
    start = staging_pipeline_start(ingestion_token)
    
    # Parallel imports
    nuclear_clean = import_nuclear_clean_data(start)
    thermal_clean = import_thermal_clean_data(start)
    create_plants_table_sql = create_power_plants_table(start)
    create_death_table_sql = create_death_table(start)
    
    # Plant data pipeline
    plant_sql = create_plant_persist_sql_query(
        start, nuclear_clean, thermal_clean
    )
    store_plants = store_plants_in_postgres(plant_sql)
    
    # Death data pipeline
    load_data = load_data_from_ingestion(create_death_table_sql)
    cleanse = cleanse_death_data(load_data)
    death_check = death_emptiness_check(cleanse)
    
    # Conditional branch for death data
    with BranchDefinition:
        if death_check == "has_data":
            store_deaths = store_deaths_in_postgres(death_check, cleanse)
            clean_tmp = clean_tmp_death_files(death_check, cleanse)
            death_branch_output = clean_tmp
        else:
            death_branch_output = death_check
    
    # Merge branches
    return staging_pipeline_end(death_branch_output, store_plants)

# ==================== TOP-LEVEL JOB ====================

@job(
    resource_defs={
        "postgres": postgres_resource,
        "redis": redis_resource
    }
)
def global_dag():
    """Top-level global DAG job."""
    start = start_global()
    ingestion_out = ingestion_pipeline(start)
    staging_out = staging_pipeline(ingestion_out)
    end_global(staging_out)

# ==================== EXECUTION ====================

if __name__ == "__main__":
    result = global_dag.execute_in_process()
    if result.success:
        print("Pipeline executed successfully")
    else:
        print(f"Pipeline failed: {result}")