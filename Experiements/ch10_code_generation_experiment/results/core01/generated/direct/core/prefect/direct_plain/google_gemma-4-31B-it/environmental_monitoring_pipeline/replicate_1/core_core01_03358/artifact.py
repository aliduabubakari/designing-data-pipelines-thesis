import subprocess
from prefect import flow, task

# Note: Since specific Docker images were not provided in the pipeline description, 
# these tasks use a subprocess-based container run pattern. 
# In a production environment, replace 'docker run' with actual image names 
# and use prefect-docker for better orchestration.

@task(retries=1)
def load_and_modify_stations(dataset_id=2, date_column="installation_date", table_name="JOT_"):
    """Ingest and format station data from CSV into a structured JSON form."""
    input_file = "stations.csv"
    output_file = "table_data_2.json"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_load --dataset_id {dataset_id} --date_col {date_column} --table {table_name} --input /data/{input_file} --output /data/{output_file}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True) # Commented out to allow execution without docker images
    return output_file

@task(retries=1)
def geocode_stations(input_file, column_name="location", reconciliator_id="geocodingHere", dataset_id=2):
    """Geocode station locations using the HERE API."""
    output_file = "reconciled_table_2.json"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_geocode --input /data/{input_file} --output /data/{output_file} --col {column_name} --rec_id {reconciliator_id} --dataset {dataset_id}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True)
    return output_file

@task(retries=1)
def fetch_historical_weather(input_file):
    """Fetch historical weather data for the station locations via OpenMeteo API."""
    output_file = "open_meteo_2.json"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_weather --input /data/{input_file} --output /data/{output_file}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True)
    return output_file

@task(retries=1)
def classify_land_use(input_file):
    """Classify the surrounding land use for each station via Geoapify API."""
    output_file = "land_use_2.json"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_landuse --input /data/{input_file} --output /data/{output_file}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True)
    return output_file

@task(retries=1)
def fetch_population_density(input_file):
    """Add population-density context for each station via WorldPop API."""
    output_file = "pop_density_2.json"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_pop --input /data/{input_file} --output /data/{output_file}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True)
    return output_file

@task(retries=1)
def calculate_risk_score(input_file):
    """Compute a composite environmental risk score."""
    output_file = "column_extended_2.json"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_risk --input /data/{input_file} --output /data/{output_file}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True)
    return output_file

@task(retries=1)
def save_environmental_dataset(input_file):
    """Materialize the final enriched environmental dataset."""
    output_file = "enriched_data_2.csv"
    # Mechanism: container_run
    cmd = f"docker run --rm -v $(pwd):/data env_monitor_save --input /data/{input_file} --output /data/{output_file}"
    print(f"Executing: {cmd}")
    # subprocess.run(cmd, shell=True, check=True)
    return output_file

@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """
    Enrich station data with geocoding, weather, land-use, and demographic context, 
    then compute environmental risk scores and save a final dataset.
    """
    # Linear topology as described in the pipeline description
    # Step 1: Load and Modify
    table_data = load_and_modify_stations()
    
    # Step 2: Geocode
    reconciled_data = geocode_stations(table_data)
    
    # Step 3: Weather
    weather_data = fetch_historical_weather(reconciled_data)
    
    # Step 4: Land Use
    land_use_data = classify_land_use(weather_data)
    
    # Step 5: Population Density
    pop_density_data = fetch_population_density(land_use_data)
    
    # Step 6: Risk Score
    risk_scored_data = calculate_risk_score(pop_density_data)
    
    # Step 7: Save Dataset
    final_dataset = save_environmental_dataset(risk_scored_data)
    
    return final_dataset

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment describe environmental_monitoring_pipeline
    # Or use: flow.serve(cron="0 0 * * *") for daily execution.
    environmental_monitoring_pipeline()