from dagster import job, op, graph, Nothing, In, Out, String, AssetMaterialization, MetadataValue
import subprocess
import requests
import json
import os
import psycopg2
from psycopg2.extras import execute_values

# Resource definitions
class PostgresResource:
    def __init__(self, host, port, database, user, password):
        self.conn = psycopg2.connect(
            host=host, port=port, database=database, user=user, password=password
        )
    
    def execute(self, query, params=None):
        with self.conn.cursor() as cur:
            if params:
                cur.execute(query, params)
            else:
                cur.execute(query)
        self.conn.commit()
    
    def close(self):
        self.conn.close()

@resource(config_schema={
    'host': String,
    'port': String,
    'database': String,
    'user': String,
    'password': String
})
def postgres_resource(init_context):
    return PostgresResource(
        host=init_context.resource_config['host'],
        port=init_context.resource_config['port'],
        database=init_context.resource_config['database'],
        user=init_context.resource_config['user'],
        password=init_context.resource_config['password']
    )

class RedisResource:
    def __init__(self, host='redis', port=6379, db=0):
        # Simplified stub - in production use redis-py
        self.host = host
        self.port = port
        self.db = db
        self.store = {}
    
    def set(self, key, value):
        self.store[key] = value
    
    def get(self, key):
        return self.store.get(key)
    
    def exists(self, key):
        return key in self.store

@resource(config_schema={
    'host': String,
    'port': String,
    'database': String
})
def redis_resource(init_context):
    return RedisResource(
        host=init_context.resource_config.get('host', 'redis'),
        port=int(init_context.resource_config.get('port', 6379)),
        db=int(init_context.resource_config.get('database', 0))
    )

# Top-level marker ops
@op
def start_global() -> Nothing:
    """Start the top-level pipeline."""
    return Nothing()

@op
def end_global(_in: Nothing) -> Nothing:
    """Mark completion of the top-level pipeline."""
    return Nothing()

# Ingestion Pipeline Ops
@op
def ingestion_start(_in: Nothing) -> Nothing:
    """Start the ingestion stage."""
    return Nothing()

@op
def get_city_code_geo() -> str:
    """Download city geographic location data via shell command."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cmd = f"curl -s {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_nuclear_json() -> str:
    """Download nuclear plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cmd = f"curl -s {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_nuclear_data(nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    output_path = "dags/data/ingestion/nuclear.csv"
    with open(nuclear_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource in the metadata
    for resource in metadata.get('resources', []):
        if resource.get('format') == 'csv' and 'nuclear' in resource.get('title', '').lower():
            csv_url = resource['url']
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            response = requests.get(csv_url)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
            return output_path
    
    raise ValueError("No nuclear CSV resource found in metadata")

@op
def get_death_resource_list() -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    return output_path

@op
def get_death_resources(death_resources_json_path: str, max_resources: int = 5) -> list:
    """Download death-data files from the resource list."""
    output_dir = "dags/data/ingestion"
    os.makedirs(output_dir, exist_ok=True)
    
    with open(death_resources_json_path, 'r') as f:
        dataset = json.load(f)
    
    downloaded_files = []
    for resource in dataset.get('resources', [])[:max_resources]:
        if resource.get('format') in ['txt', 'csv']:
            file_url = resource['url']
            file_name = f"death_{resource['id']}.txt"
            output_path = os.path.join(output_dir, file_name)
            response = requests.get(file_url)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
            downloaded_files.append(output_path)
    
    return downloaded_files

@op
def get_thermal_json() -> str:
    """Download thermal plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cmd = f"curl -s {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_thermal_data(thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    with open(thermal_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource in the metadata
    for resource in metadata.get('resources', []):
        if resource.get('format') == 'csv' and 'thermal' in resource.get('title', '').lower():
            csv_url = resource['url']
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            response = requests.get(csv_url)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
            return output_path
    
    raise ValueError("No thermal CSV resource found in metadata")

@op
def ingestion_end(_in: Nothing) -> Nothing:
    """End the ingestion stage."""
    return Nothing()

# Ingestion Pipeline Graph
@graph
def ingestion_pipeline(control_token: Nothing) -> Nothing:
    """Ingestion stage subgraph."""
    start = ingestion_start(control_token)
    
    # Parallel ingestion tasks
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resources_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    # Dependent extraction tasks
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resources_list)
    thermal_data = get_thermal_data(thermal_json)
    
    # All tasks complete before ending
    ingestion_end(start)
    ingestion_end(city_geo)
    ingestion_end(nuclear_data)
    ingestion_end(death_resources)
    ingestion_end(thermal_data)
    
    return Nothing()

# Staging Pipeline Ops
@op
def staging_start(_in: Nothing) -> Nothing:
    """Start the staging stage."""
    return Nothing()

@op
def import_nuclear_clean_data(nuclear_csv_path: str) -> str:
    """Clean and transform nuclear plant data."""
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Simplified cleaning - in production would have actual transformations
    with open(nuclear_csv_path, 'r') as infile, open(output_path, 'w') as outfile:
        # Skip header and write cleaned data (stub)
        for i, line in enumerate(infile):
            if i == 0:
                outfile.write(line)  # Keep header
            else:
                # Basic cleaning: remove extra whitespace
                cleaned = ','.join([field.strip() for field in line.strip().split(',')])
                outfile.write(cleaned + '\n')
    
    return output_path

@op
def import_thermal_clean_data(thermal_csv_path: str) -> str:
    """Clean and transform thermal plant data."""
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(thermal_csv_path, 'r') as infile, open(output_path, 'w') as outfile:
        for i, line in enumerate(infile):
            if i == 0:
                outfile.write(line)
            else:
                cleaned = ','.join([field.strip() for field in line.strip().split(',')])
                outfile.write(cleaned + '\n')
    
    return output_path

@op(required_resource_keys={'postgres'})
def create_power_plants_table(context, sql_file_path: str) -> Nothing:
    """Create the power plants table."""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    context.resources.postgres.execute(sql)
    return Nothing()

@op(required_resource_keys={'postgres'})
def create_death_table(context, sql_file_path: str) -> Nothing:
    """Create the deaths table."""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    context.resources.postgres.execute(sql)
    return Nothing()

@op(required_resource_keys={'redis'})
def load_data_from_ingestion(context, death_files: list) -> Nothing:
    """Load death-data files and track imports in Redis."""
    redis_client = context.resources.redis
    
    # Store raw death data in Redis
    all_data = []
    for file_path in death_files:
        with open(file_path, 'r') as f:
            for line in f:
                all_data.append(line.strip())
    
    redis_client.set('death_raw', '\n'.join(all_data))
    redis_client.set('imported_death_files', json.dumps(death_files))
    
    return Nothing()

@op(required_resource_keys={'redis'})
def cleanse_death_data(context, city_geo_path: str) -> str:
    """Process raw death data and generate SQL insertion statements."""
    redis_client = context.resources.redis
    raw_data = redis_client.get('death_raw')
    
    if not raw_data:
        raise ValueError("No death data found in Redis")
    
    # Load city geo lookup
    city_lookup = {}
    with open(city_geo_path, 'r') as f:
        for i, line in enumerate(f):
            if i == 0:
                continue
            parts = line.strip().split(',')
            if len(parts) >= 2:
                city_lookup[parts[0]] = parts[1]  # code -> name
    
    # Generate SQL
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    sql_statements = []
    for line in raw_data.split('\n'):
        if not line.strip():
            continue
        # Parse death record (stub format)
        parts = line.split(';')
        if len(parts) >= 3:
            city_code = parts[0]
            city_name = city_lookup.get(city_code, 'UNKNOWN')
            date = parts[1]
            count = parts[2]
            sql_statements.append(
                f"INSERT INTO deaths (city_code, city_name, death_date, count) VALUES "
                f"('{city_code}', '{city_name}', '{date}', {count});"
            )
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return output_path

@op
def death_emptiness_check(sql_file_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    if not os.path.exists(sql_file_path):
        return False
    
    with open(sql_file_path, 'r') as f:
        content = f.read().strip()
    
    return len(content) > 0

@op(required_resource_keys={'postgres'})
def store_deaths_in_postgres(context, sql_file_path: str) -> Nothing:
    """Insert death data into PostgreSQL."""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    
    # Execute each statement
    for statement in sql.split(';'):
        stmt = statement.strip()
        if stmt:
            context.resources.postgres.execute(stmt)
    
    return Nothing()

@op(required_resource_keys={'redis'})
def clean_tmp_death_files(context) -> Nothing:
    """Clean temporary death-data artifacts."""
    redis_client = context.resources.redis
    redis_client.delete('death_raw')
    redis_client.delete('imported_death_files')
    
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)
    
    return Nothing()

@op
def create_plant_persist_sql_query(nuclear_clean_path: str, thermal_clean_path: str) -> str:
    """Generate SQL insertion statements for plant data."""
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    sql_statements = []
    
    # Process nuclear plants
    with open(nuclear_clean_path, 'r') as f:
        header = f.readline().strip().split(',')
        for line in f:
            values = line.strip().split(',')
            if len(values) >= len(header):
                # Map to power_plants table columns (stub)
                sql_statements.append(
                    f"INSERT INTO power_plants (name, type, capacity, city_code) VALUES "
                    f"('{values[0]}', 'NUCLEAR', {float(values[1]) if values[1] else 0}, '{values[2] if len(values) > 2 else ''}');"
                )
    
    # Process thermal plants
    with open(thermal_clean_path, 'r') as f:
        f.readline()  # skip header
        for line in f:
            values = line.strip().split(',')
            if len(values) >= 3:
                sql_statements.append(
                    f"INSERT INTO power_plants (name, type, capacity, city_code) VALUES "
                    f"('{values[0]}', 'THERMAL', {float(values[1]) if values[1] else 0}, '{values[2]}');"
                )
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return output_path

@op(required_resource_keys={'postgres'})
def store_plants_in_postgres(context, sql_file_path: str) -> Nothing:
    """Insert plant data into PostgreSQL."""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    
    for statement in sql.split(';'):
        stmt = statement.strip()
        if stmt:
            context.resources.postgres.execute(stmt)
    
    return Nothing()

@op
def staging_end(_in: Nothing) -> Nothing:
    """End the staging stage."""
    return Nothing()

# Staging Pipeline Graph
@graph
def staging_pipeline(control_token: Nothing) -> Nothing:
    """Staging stage subgraph."""
    start = staging_start(control_token)
    
    # Parallel table creation
    create_death_tbl = create_death_table("dags/sql/create_death_table.sql")
    create_plants_tbl = create_power_plants_table("dags/sql/create_power_plant_table.sql")
    
    # Death data pipeline
    load_death = load_data_from_ingestion(start)  # depends on start for ordering
    cleanse_death = cleanse_death_data("dags/data/ingestion/city_geo_loc.csv")
    death_check = death_emptiness_check(cleanse_death)
    
    # Conditional branch for death persistence
    with death_check as should_store:
        store_deaths = store_deaths_in_postgres(cleanse_death)
        clean_death_files = clean_tmp_death_files()
        death_branch_end = staging_end(store_deaths)
        death_branch_end = staging_end(clean_death_files)
    
    without_death_store = staging_end(death_check)
    
    # Plant data pipeline (sequential)
    import_nuclear = import_nuclear_clean_data("dags/data/ingestion/nuclear.csv")
    import_thermal = import_thermal_clean_data("dags/data/ingestion/thermal_plants_.csv")
    create_plant_sql = create_plant_persist_sql_query(import_nuclear, import_thermal)
    store_plants = store_plants_in_postgres(create_plant_sql)
    
    # Final staging end (waits for both tracks)
    final_end = staging_end(store_plants)
    final_end = staging_end(cleanse_death)  # ensure death track completes
    
    return Nothing()

# Top-level Job
@job(resource_defs={'postgres': postgres_resource, 'redis': redis_resource})
def global_dag():
    """Government Data Integration Pipeline."""
    start = start_global()
    ingestion_result = ingestion_pipeline(start)
    staging_result = staging_pipeline(ingestion_result)
    end_global(staging_result)

if __name__ == '__main__':
    # Example configuration for local execution
    run_config = {
        'resources': {
            'postgres': {
                'config': {
                    'host': 'localhost',
                    'port': '5432',
                    'database': 'gov_data',
                    'user': 'postgres',
                    'password': 'password'
                }
            },
            'redis': {
                'config': {
                    'host': 'localhost',
                    'port': '6379',
                    'database': '0'
                }
            }
        }
    }
    global_dag.execute_in_process(run_config=run_config)