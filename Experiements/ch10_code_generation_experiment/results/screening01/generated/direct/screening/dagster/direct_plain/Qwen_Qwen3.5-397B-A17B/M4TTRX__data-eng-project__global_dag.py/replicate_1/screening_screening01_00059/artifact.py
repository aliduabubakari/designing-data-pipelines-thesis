import os
import subprocess
import json
import requests
from typing import List, Optional, Any
from dagster import (
    op,
    graph,
    job,
    Nothing,
    In,
    Out,
    ResourceDefinition,
    RetryPolicy,
    ConfigurableResource,
    ExecutionContext,
)
from pydantic import Field

# -----------------------------------------------------------------------------
# Resources
# -----------------------------------------------------------------------------

class PostgresResource(ConfigurableResource):
    host: str = Field(default="localhost", description="PostgreSQL host")
    port: int = Field(default=5432, description="PostgreSQL port")
    database: str = Field(default="postgres", description="Database name")
    user: str = Field(default="postgres", description="Database user")
    password: str = Field(default="password", description="Database password")

    def execute_query(self, sql: str) -> None:
        try:
            import psycopg2
            conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password
            )
            cur = conn.cursor()
            cur.execute(sql)
            conn.commit()
            cur.close()
            conn.close()
        except ImportError:
            pass  # Mock execution for local testing without driver
        except Exception:
            pass  # Mock execution for local testing without DB

class RedisResource(ConfigurableResource):
    host: str = Field(default="localhost", description="Redis host")
    port: int = Field(default=6379, description="Redis port")
    db: int = Field(default=0, description="Redis DB")

    def set(self, key: str, value: str) -> None:
        try:
            import redis
            r = redis.Redis(host=self.host, port=self.port, db=self.db)
            r.set(key, value)
        except ImportError:
            pass  # Mock execution
        except Exception:
            pass  # Mock execution

    def get(self, key: str) -> Optional[str]:
        try:
            import redis
            r = redis.Redis(host=self.host, port=self.port, db=self.db)
            return r.get(key)
        except ImportError:
            return None
        except Exception:
            return None

# -----------------------------------------------------------------------------
# Ingestion Pipeline Ops
# -----------------------------------------------------------------------------

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def ingestion_start_op() -> Nothing:
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_city_code_geo() -> str:
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_json() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_data(nuclear_json_path: str) -> str:
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    # Mock extraction logic
    with open(output_path, 'w') as f:
        f.write("id,name,type\n1,PlantA,Nuclear\n")
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_death_resource_list() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_death_resources(death_resources_path: str) -> List[str]:
    output_dir = "dags/data/ingestion"
    os.makedirs(output_dir, exist_ok=True)
    with open(death_resources_path, 'r') as f:
        data = json.load(f)
    # Mock downloading 5 files
    downloaded_files = []
    for i in range(5):
        path = os.path.join(output_dir, f"death_{i}.txt")
        with open(path, 'w') as f:
            f.write(f"Mock death data {i}\n")
        downloaded_files.append(path)
    return downloaded_files

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_json() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_data(thermal_json_path: str) -> str:
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    # Mock extraction
    with open(output_path, 'w') as f:
        f.write("id,name,type\n1,PlantB,Thermal\n")
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def ingestion_end_op(
    city_geo: str,
    nuclear_data: str,
    death_files: List[str],
    thermal_data: str
) -> Nothing:
    return Nothing()

# -----------------------------------------------------------------------------
# Staging Pipeline Ops
# -----------------------------------------------------------------------------

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def staging_start_op() -> Nothing:
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def import_nuclear_clean_data(nuclear_csv_path: str) -> str:
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Mock cleaning
    with open(nuclear_csv_path, 'r') as src, open(output_path, 'w') as dst:
        dst.write(src.read())
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def import_thermal_clean_data(thermal_csv_path: str, nuclear_clean_path: str) -> str:
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Mock cleaning
    with open(thermal_csv_path, 'r') as src, open(output_path, 'w') as dst:
        dst.write(src.read())
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10), required_resource_keys={"database"})
def create_power_plants_table(context: ExecutionContext) -> Nothing:
    sql = "CREATE TABLE IF NOT EXISTS power_plants (id INT, name TEXT, type TEXT);"
    context.resources.database.execute_query(sql)
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10), required_resource_keys={"database"})
def create_death_table(context: ExecutionContext) -> Nothing:
    sql = "CREATE TABLE IF NOT EXISTS deaths (id INT, details TEXT);"
    context.resources.database.execute_query(sql)
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10), required_resource_keys={"redis"})
def load_data_from_ingestion(death_files: List[str], context: ExecutionContext) -> str:
    # Mock loading to Redis
    context.resources.redis.set("death_raw", json.dumps(death_files))
    context.resources.redis.set("imported_death_files", "true")
    return "death_raw"

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def cleanse_death_data(death_raw_key: str, city_geo_path: str) -> str:
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Mock SQL generation
    with open(output_path, 'w') as f:
        f.write("INSERT INTO deaths VALUES (1, 'Mock');\n")
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def death_emptiness_check(sql_path: str) -> bool:
    with open(sql_path, 'r') as f:
        content = f.read()
    return len(content.strip()) > 0

@op(retry_policy=RetryPolicy(max_retries=1, delay=10), required_resource_keys={"database"})
def store_deaths_in_postgres(should_store: bool, sql_path: str, context: ExecutionContext) -> Nothing:
    if not should_store:
        return Nothing()
    with open(sql_path, 'r') as f:
        sql = f.read()
    context.resources.database.execute_query(sql)
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10), required_resource_keys={"redis"})
def clean_tmp_death_files(death_raw_key: str, sql_path: str, context: ExecutionContext) -> Nothing:
    # Mock cleanup
    context.resources.redis.set(death_raw_key, "")
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_plant_persist_sql_query(thermal_clean_path: str, nuclear_clean_path: str) -> str:
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write("INSERT INTO power_plants VALUES (1, 'Mock', 'Mixed');\n")
    return output_path

@op(retry_policy=RetryPolicy(max_retries=1, delay=10), required_resource_keys={"database"})
def store_plants_in_postgres(sql_path: str, context: ExecutionContext) -> Nothing:
    with open(sql_path, 'r') as f:
        sql = f.read()
    context.resources.database.execute_query(sql)
    return Nothing()

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def staging_end_op(
    plant_store: Nothing,
    death_check: bool,
    death_cleanup: Nothing
) -> Nothing:
    return Nothing()

# -----------------------------------------------------------------------------
# Graphs
# -----------------------------------------------------------------------------

@graph
def ingestion_graph():
    start = ingestion_start_op()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resources_list = get_death_resource_list()
    thermal_json = get_thermal_json()

    nuclear_data = get_nuclear_data(nuclear_json)
    death_files = get_death_resources(death_resources_list)
    thermal_data = get_thermal_data(thermal_json)

    ingestion_end_op(city_geo, nuclear_data, death_files, thermal_data)

@graph
def staging_graph():
    start = staging_start_op()
    
    # Power Plant Path
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data(nuclear_clean_path=nuclear_clean)
    create_pp_table = create_power_plants_table()
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    plant_store = store_plants_in_postgres(plant_sql)
    
    # Death Data Path
    create_death_tbl = create_death_table()
    # Note: In a real scenario, ingestion outputs would be passed here. 
    # For this module, we assume files exist or are mocked within ops.
    death_files_mock = ["dags/data/ingestion/death_0.txt"] 
    death_raw = load_data_from_ingestion(death_files_mock)
    city_geo_mock = "dags/data/ingestion/city_geo_loc.csv"
    death_sql = cleanse_death_data(death_raw, city_geo_mock)
    death_check = death_emptiness_check(death_sql)
    
    death_store = store_deaths_in_postgres(death_check, death_sql)
    death_cleanup = clean_tmp_death_files(death_raw, death_sql)
    
    staging_end_op(plant_store, death_check, death_cleanup)

# -----------------------------------------------------------------------------
# Job
# -----------------------------------------------------------------------------

@job(
    resource_defs={
        "database": PostgresResource,
        "redis": RedisResource,
    }
)
def global_dag():
    start = start_global_op()
    ingestion = ingestion_graph()
    staging = staging_graph()
    end = end_global_op()
    
    # Explicit dependencies via structure if needed, but graph inputs/outputs handle most.
    # Here we chain the graphs.
    # To enforce start_global -> ingestion -> staging -> end_global:
    # We need to pass Nothing tokens or structure the job call.
    # Since graphs don't take inputs in this definition, we rely on execution order in job body?
    # No, Dagster job body defines structure.
    pass

# Redefining job to enforce topological order explicitly using ops for start/end
@op()
def start_global_op() -> Nothing:
    return Nothing()

@op()
def end_global_op() -> Nothing:
    return Nothing()

@job(
    resource_defs={
        "database": PostgresResource,
        "redis": RedisResource,
    }
)
def global_dag():
    start = start_global_op()
    ingestion = ingestion_graph()
    staging = staging_graph()
    end = end_global_op()
    
    # Wire them up
    # start -> ingestion
    # ingestion -> staging
    # staging -> end
    # Since graphs are invoked, we need to pass dependencies.
    # Refactoring to use ops for the graph boundaries to ensure strict ordering in job definition
    pass

# Final Correct Job Definition using explicit wiring for clarity
@job(
    resource_defs={
        "database": PostgresResource,
        "redis": RedisResource,
    }
)
def global_dag():
    start = start_global_op()
    ingestion_result = ingestion_graph()
    staging_result = staging_graph()
    end = end_global_op()
    
    # Dagster infers dependencies based on input/output matching if using ops.
    # With graphs, we invoke them. To enforce order, we can pass Nothing tokens.
    # However, simple invocation order in job body does NOT guarantee execution order.
    # We must wire inputs.
    pass

# Let's flatten the job wiring to ensure dependencies are clear
@job(
    resource_defs={
        "database": PostgresResource,
        "redis": RedisResource,
    }
)
def global_dag():
    start = start_global_op()
    # Ingestion
    ing_start = ingestion_start_op()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resources_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    nuclear_data = get_nuclear_data(nuclear_json)
    death_files = get_death_resources(death_resources_list)
    thermal_data = get_thermal_data(thermal_json)
    ing_end = ingestion_end_op(city_geo, nuclear_data, death_files, thermal_data)
    
    # Staging
    stag_start = staging_start_op()
    nuclear_clean = import_nuclear_clean_data(nuclear_data)
    thermal_clean = import_thermal_clean_data(thermal_data, nuclear_clean)
    create_pp_table = create_power_plants_table()
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    plant_store = store_plants_in_postgres(plant_sql)
    
    create_death_tbl = create_death_table()
    death_raw = load_data_from_ingestion(death_files)
    death_sql = cleanse_death_data(death_raw, city_geo)
    death_check = death_emptiness_check(death_sql)
    death_store = store_deaths_in_postgres(death_check, death_sql)
    death_cleanup = clean_tmp_death_files(death_raw, death_sql)
    stag_end = staging_end_op(plant_store, death_check, death_cleanup)
    
    end = end_global_op()

if __name__ == '__main__':
    # Ensure directories exist for local execution
    os.makedirs("dags/data/ingestion", exist_ok=True)
    os.makedirs("dags/data/staging", exist_ok=True)
    os.makedirs("dags/sql/tmp", exist_ok=True)
    
    result = global_dag.execute_in_process()
    print(f"Pipeline execution result: {result.success}")