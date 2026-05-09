import json
import subprocess
import pandas as pd
from prefect import flow, task

# Note: For a production environment, the 'container_run' mechanism would typically 
# use the Prefect Docker Work Pool or a Kubernetes Work Pool. 
# Here, we implement a safe subprocess-based container runner to simulate the mechanism.

@task(retries=1)
def container_run_task(image: str, command: str, input_file: str, output_file: str, params: dict):
    """
    Simulates the 'container_run' mechanism using a subprocess call.
    In a real Prefect deployment, this would be handled by a DockerWorkPool.
    """
    print(f"Running container: {image}")
    print(f"Command: {command}")
    print(f"Params: {params}")
    print(f"Input: {input_file} -> Output: {output_file}")
    
    # Simulating the container execution logic
    # In reality, this would be: subprocess.run(["docker", "run", image, ...])
    # For this executable module, we simulate the file transformation.
    try:
        # Mocking the data transformation process
        if input_file == "stations.csv":
            # Create dummy input if it doesn't exist for execution purposes
            df = pd.DataFrame({"id": [1], "location": ["Berlin"], "installation_date": ["2023-01-01"]})
            df.to_csv("stations.csv", index=False)
            data = df.to_dict(orient="records")
        else:
            with open(input_file, "r") as f:
                data = json.load(f)
        
        # Simulate processing
        processed_data = data
        
        # Write output
        if output_file.endswith(".csv"):
            pd.DataFrame(processed_data).to_csv(output_file, index=False)
        else:
            with open(output_file, "w") as f:
                json.dump(processed_data, f)
                
        return output_file
    except Exception as e:
        print(f"Container execution failed: {e}")
        raise e

@task(retries=1)
def load_and_modify_stations(input_file: str) -> str:
    params = {
        "dataset_id": 2,
        "date_column": "installation_date",
        "table_name": "JOT_"
    }
    return container_run_task(
        image="env-monitor-loader:latest",
        command="python load_script.py",
        input_file=input_file,
        output_file="table_data_2.json",
        params=params
    )

@task(retries=1)
def geocode_stations(input_file: str) -> str:
    params = {
        "column_name": "location",
        "reconciliator_id": "geocodingHere",
        "dataset_id": 2
    }
    return container_run_task(
        image="env-monitor-geocoder:latest",
        command="python geocode_script.py",
        input_file=input_file,
        output_file="reconciled_table_2.json",
        params=params
    )

@task(retries=1)
def fetch_historical_weather(input_file: str) -> str:
    params = {
        "api": "OpenMeteo",
        "lat_col": "latitude",
        "lon_col": "longitude"
    }
    return container_run_task(
        image="env-monitor-weather:latest",
        command="python weather_fetch.py",
        input_file=input_file,
        output_file="open_meteo_2.json",
        params=params
    )

@task(retries=1)
def classify_land_use(input_file: str) -> str:
    params = {
        "api": "Geoapify",
        "spatial_lookup": "enabled"
    }
    return container_run_task(
        image="env-monitor-landuse:latest",
        command="python landuse_classify.py",
        input_file=input_file,
        output_file="land_use_2.json",
        params=params
    )

@task(retries=1)
def fetch_population_density(input_file: str) -> str:
    params = {
        "api": "WorldPop"
    }
    return container_run_task(
        image="env-monitor-popdensity:latest",
        command="python pop_fetch.py",
        input_file=input_file,
        output_file="pop_density_2.json",
        params=params
    )

@task(retries=1)
def calculate_risk_score(input_file: str) -> str:
    params = {
        "formula": "composite_environmental_risk_v1"
    }
    return container_run_task(
        image="env-monitor-risk:latest",
        command="python risk_calc.py",
        input_file=input_file,
        output_file="column_extended_2.json",
        params=params
    )

@task(retries=1)
def save_environmental_dataset(input_file: str) -> str:
    return container_run_task(
        image="env-monitor-saver:latest",
        command="python save_script.py",
        input_file=input_file,
        output_file="enriched_data_2.csv",
        params={}
    )

@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline(input_csv: str = "stations.csv"):
    """
    Orchestrates the enrichment of station data with geocoding, weather, 
    land-use, and demographic context.
    """
    # Step 1: Load and Modify
    table_data = load_and_modify_stations(input_csv)
    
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
    
    # Step 7: Save Final Dataset
    final_dataset = save_environmental_dataset(risk_scored_data)
    
    return final_dataset

if __name__ == "__main__":
    # To schedule this flow, one would create a deployment:
    # prefect deployment build environmental_monitoring_pipeline.py:environmental_monitoring_pipeline -n prod
    # and then set a schedule via the Prefect UI or CLI.
    environmental_monitoring_pipeline()