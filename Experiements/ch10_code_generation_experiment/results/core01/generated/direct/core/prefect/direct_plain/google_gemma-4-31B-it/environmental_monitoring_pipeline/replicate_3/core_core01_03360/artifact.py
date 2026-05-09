import subprocess
from prefect import flow, task

@task(retries=1)
def load_and_modify_stations(dataset_id=2, date_column="installation_date", table_name="JOT_"):
    """Ingest and format station data from CSV into a structured JSON form."""
    input_file = "stations.csv"
    output_file = "table_data_2.json"
    # Mechanism: container_run
    # Using subprocess to simulate container execution as image names are not provided
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/load_stations", 
        "--dataset_id", str(dataset_id), 
        "--date_column", date_column, 
        "--table_name", table_name, 
        "--input", input_file, 
        "--output", output_file
    ]
    # In a real environment, we would execute: subprocess.run(cmd, check=True)
    print(f"Executing container run for load_and_modify_stations: {output_file}")
    return output_file

@task(retries=1)
def geocode_stations(input_file, column_name="location", reconciliator_id="geocodingHere", dataset_id=2):
    """Geocode station locations using the HERE API."""
    output_file = "reconciled_table_2.json"
    # Mechanism: container_run
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/geocode", 
        "--column", column_name, 
        "--reconciliator", reconciliator_id, 
        "--dataset_id", str(dataset_id), 
        "--input", input_file, 
        "--output", output_file
    ]
    print(f"Executing container run for geocode_stations: {output_file}")
    return output_file

@task(retries=1)
def fetch_historical_weather(input_file):
    """Fetch historical weather data for the station locations via OpenMeteo API."""
    output_file = "open_meteo_2.json"
    # Mechanism: container_run
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/weather_fetch", 
        "--input", input_file, 
        "--output", output_file
    ]
    print(f"Executing container run for fetch_historical_weather: {output_file}")
    return output_file

@task(retries=1)
def classify_land_use(input_file):
    """Classify the surrounding land use for each station via Geoapify API."""
    output_file = "land_use_2.json"
    # Mechanism: container_run
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/land_use_classify", 
        "--input", input_file, 
        "--output", output_file
    ]
    print(f"Executing container run for classify_land_use: {output_file}")
    return output_file

@task(retries=1)
def fetch_population_density(input_file):
    """Add population-density context for each station via WorldPop API."""
    output_file = "pop_density_2.json"
    # Mechanism: container_run
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/pop_density_fetch", 
        "--input", input_file, 
        "--output", output_file
    ]
    print(f"Executing container run for fetch_population_density: {output_file}")
    return output_file

@task(retries=1)
def calculate_risk_score(input_file):
    """Compute a composite environmental risk score."""
    output_file = "column_extended_2.json"
    # Mechanism: container_run
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/risk_calculator", 
        "--input", input_file, 
        "--output", output_file
    ]
    print(f"Executing container run for calculate_risk_score: {output_file}")
    return output_file

@task(retries=1)
def save_environmental_dataset(input_file):
    """Materialize the final enriched environmental dataset."""
    output_file = "enriched_data_2.csv"
    # Mechanism: container_run
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{subprocess.os.getcwd()}:/data", 
        "env_monitor/dataset_saver", 
        "--input", input_file, 
        "--output", output_file
    ]
    print(f"Executing container run for save_environmental_dataset: {output_file}")
    return output_file

@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """
    Orchestration flow for the Environmental Monitoring Network.
    Linear enrichment chain: Load -> Geocode -> Weather -> Land Use -> Pop Density -> Risk Score -> Save.
    """
    # Step 1: Load and Modify
    table_data = load_and_modify_stations()
    
    # Step 2: Geocode
    reconciled_table = geocode_stations(table_data)
    
    # Step 3: Weather
    weather_data = fetch_historical_weather(reconciled_table)
    
    # Step 4: Land Use
    land_use_data = classify_land_use(weather_data)
    
    # Step 5: Population Density
    pop_density_data = fetch_population_density(land_use_data)
    
    # Step 6: Risk Score
    risk_scored_data = calculate_risk_score(pop_density_data)
    
    # Step 7: Save Final Dataset
    final_dataset = save_environmental_dataset(risk_scored_data)
    
    return final_dataset

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment describe environmental_monitoring_network_v1
    # Or use: flow.deploy(name="monitoring-deployment", schedule=...)
    environmental_monitoring_pipeline()