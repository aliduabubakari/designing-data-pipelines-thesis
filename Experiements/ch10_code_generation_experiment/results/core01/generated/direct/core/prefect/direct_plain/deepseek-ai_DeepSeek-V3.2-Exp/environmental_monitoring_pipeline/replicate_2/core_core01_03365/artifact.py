import asyncio
import subprocess
import json
import pandas as pd
from pathlib import Path
from typing import Dict, Any, Optional
from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.blocks.system import Secret
import requests
from prefect.logging import get_run_logger


@task(retries=1)
def load_and_modify_stations(
    input_path: str = "stations.csv",
    output_path: str = "table_data_2.json",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_"
) -> str:
    """
    Ingest and format station data from CSV into structured JSON.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Loading stations from {input_path}")
    
    # Simulate container run - in reality would use DockerContainer
    # For demonstration, we'll implement the logic directly
    try:
        df = pd.read_csv(input_path)
        
        # Format data
        formatted_data = []
        for idx, row in df.iterrows():
            record = {
                "id": f"{table_name}{idx}",
                "dataset_id": dataset_id,
                "location": row.get("location", ""),
                "installation_date": row.get(date_column, ""),
                "original_data": row.to_dict()
            }
            formatted_data.append(record)
        
        # Save to JSON
        with open(output_path, 'w') as f:
            json.dump(formatted_data, f, indent=2)
        
        logger.info(f"Formatted {len(formatted_data)} stations to {output_path}")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to load and modify stations: {e}")
        raise


@task(retries=1)
def geocode_stations(
    input_path: str,
    output_path: str = "reconciled_table_2.json",
    column_name: str = "location",
    reconciliator_id: str = "geocodingHere",
    dataset_id: int = 2
) -> str:
    """
    Geocode station locations using HERE API.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Geocoding stations from {input_path}")
    
    try:
        # Load input data
        with open(input_path, 'r') as f:
            stations = json.load(f)
        
        # Get API key from secret (simulated)
        api_key = Secret.load("here-api-key").get()
        
        geocoded_stations = []
        for station in stations:
            location = station.get(column_name, "")
            if not location:
                logger.warning(f"Station {station.get('id')} has no location")
                geocoded_stations.append(station)
                continue
            
            # Simulate HERE API call
            # In reality: requests.get(f"https://geocode.search.hereapi.com/v1/geocode?q={location}&apiKey={api_key}")
            simulated_response = {
                "lat": 40.7128,  # Example coordinates
                "lon": -74.0060,
                "address": f"Geocoded: {location}",
                "confidence": 0.9
            }
            
            enriched_station = station.copy()
            enriched_station.update({
                "geocoded_location": simulated_response,
                "latitude": simulated_response["lat"],
                "longitude": simulated_response["lon"],
                "reconciliator_id": reconciliator_id,
                "dataset_id": dataset_id
            })
            geocoded_stations.append(enriched_station)
        
        # Save results
        with open(output_path, 'w') as f:
            json.dump(geocoded_stations, f, indent=2)
        
        logger.info(f"Geocoded {len(geocoded_stations)} stations to {output_path}")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to geocode stations: {e}")
        raise


@task(retries=1)
def fetch_historical_weather(
    input_path: str,
    output_path: str = "open_meteo_2.json"
) -> str:
    """
    Fetch historical weather data for station locations.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Fetching weather data from {input_path}")
    
    try:
        # Load geocoded stations
        with open(input_path, 'r') as f:
            stations = json.load(f)
        
        weather_enriched_stations = []
        for station in stations:
            lat = station.get("latitude")
            lon = station.get("longitude")
            
            if lat is None or lon is None:
                logger.warning(f"Station {station.get('id')} missing coordinates")
                weather_enriched_stations.append(station)
                continue
            
            # Simulate OpenMeteo API call
            # In reality: requests.get(f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&hourly=temperature_2m")
            simulated_weather = {
                "temperature_avg": 15.5,
                "precipitation_total": 850.2,
                "humidity_avg": 65.8,
                "wind_speed_avg": 3.2,
                "data_source": "OpenMeteo"
            }
            
            enriched_station = station.copy()
            enriched_station["weather_data"] = simulated_weather
            weather_enriched_stations.append(enriched_station)
        
        # Save results
        with open(output_path, 'w') as f:
            json.dump(weather_enriched_stations, f, indent=2)
        
        logger.info(f"Weather data fetched for {len(weather_enriched_stations)} stations")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to fetch weather data: {e}")
        raise


@task(retries=1)
def classify_land_use(
    input_path: str,
    output_path: str = "land_use_2.json"
) -> str:
    """
    Classify surrounding land use for each station.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Classifying land use from {input_path}")
    
    try:
        # Load weather-enriched stations
        with open(input_path, 'r') as f:
            stations = json.load(f)
        
        # Simulate Geoapify API call
        land_use_categories = ["Urban", "Agricultural", "Forest", "Water", "Industrial"]
        
        land_use_stations = []
        for station in stations:
            lat = station.get("latitude")
            lon = station.get("longitude")
            
            if lat is None or lon is None:
                logger.warning(f"Station {station.get('id')} missing coordinates")
                land_use_stations.append(station)
                continue
            
            # Simulate land use classification
            # In reality: requests.get(f"https://api.geoapify.com/v1/geocode/reverse?lat={lat}&lon={lon}&type=landuse")
            simulated_land_use = {
                "primary_category": land_use_categories[int(abs(lat * 100)) % len(land_use_categories)],
                "secondary_categories": ["Residential", "Commercial"],
                "coverage_radius_km": 5,
                "data_source": "Geoapify"
            }
            
            enriched_station = station.copy()
            enriched_station["land_use"] = simulated_land_use
            land_use_stations.append(enriched_station)
        
        # Save results
        with open(output_path, 'w') as f:
            json.dump(land_use_stations, f, indent=2)
        
        logger.info(f"Land use classified for {len(land_use_stations)} stations")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to classify land use: {e}")
        raise


@task(retries=1)
def fetch_population_density(
    input_path: str,
    output_path: str = "pop_density_2.json"
) -> str:
    """
    Add population-density context for each station.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Fetching population density from {input_path}")
    
    try:
        # Load land-use classified stations
        with open(input_path, 'r') as f:
            stations = json.load(f)
        
        # Simulate WorldPop API call
        population_stations = []
        for station in stations:
            lat = station.get("latitude")
            lon = station.get("longitude")
            
            if lat is None or lon is None:
                logger.warning(f"Station {station.get('id')} missing coordinates")
                population_stations.append(station)
                continue
            
            # Simulate population density data
            # In reality: requests.get(f"https://api.worldpop.org/v1/services/population?latitude={lat}&longitude={lon}")
            simulated_population = {
                "density_per_sqkm": 2500 + (abs(lat * 1000) % 5000),
                "total_population": 50000 + (abs(lon * 1000) % 100000),
                "year": 2023,
                "data_source": "WorldPop"
            }
            
            enriched_station = station.copy()
            enriched_station["population_data"] = simulated_population
            population_stations.append(enriched_station)
        
        # Save results
        with open(output_path, 'w') as f:
            json.dump(population_stations, f, indent=2)
        
        logger.info(f"Population data fetched for {len(population_stations)} stations")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to fetch population density: {e}")
        raise


@task(retries=1)
def calculate_risk_score(
    input_path: str,
    output_path: str = "column_extended_2.json"
) -> str:
    """
    Compute composite environmental risk score.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Calculating risk scores from {input_path}")
    
    try:
        # Load population-enriched stations
        with open(input_path, 'r') as f:
            stations = json.load(f)
        
        scored_stations = []
        for station in stations:
            # Extract relevant data for scoring
            weather = station.get("weather_data", {})
            land_use = station.get("land_use", {})
            population = station.get("population_data", {})
            
            # Simple risk scoring formula (example)
            # Higher temperature = higher risk
            temp_score = min(max((weather.get("temperature_avg", 0) - 10) / 20, 0), 1)
            
            # Higher precipitation = higher risk
            precip_score = min(max(weather.get("precipitation_total", 0) / 2000, 0), 1)
            
            # Urban areas = higher risk
            land_use_score = 0.8 if land_use.get("primary_category") == "Urban" else 0.3
            
            # Higher population density = higher risk
            pop_score = min(max(population.get("density_per_sqkm", 0) / 10000, 0), 1)
            
            # Composite score (weighted average)
            risk_score = 0.3 * temp_score + 0.2 * precip_score + 0.3 * land_use_score + 0.2 * pop_score
            
            enriched_station = station.copy()
            enriched_station["risk_score"] = round(risk_score, 3)
            enriched_station["risk_components"] = {
                "temperature_risk": round(temp_score, 3),
                "precipitation_risk": round(precip_score, 3),
                "land_use_risk": round(land_use_score, 3),
                "population_risk": round(pop_score, 3)
            }
            enriched_station["risk_category"] = "High" if risk_score > 0.7 else "Medium" if risk_score > 0.4 else "Low"
            
            scored_stations.append(enriched_station)
        
        # Save results
        with open(output_path, 'w') as f:
            json.dump(scored_stations, f, indent=2)
        
        logger.info(f"Risk scores calculated for {len(scored_stations)} stations")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to calculate risk scores: {e}")
        raise


@task(retries=1)
def save_environmental_dataset(
    input_path: str,
    output_path: str = "enriched_data_2.csv"
) -> str:
    """
    Materialize final enriched environmental dataset.
    Uses container_run mechanism.
    """
    logger = get_run_logger()
    logger.info(f"Saving final dataset from {input_path}")
    
    try:
        # Load risk-scored stations
        with open(input_path, 'r') as f:
            stations = json.load(f)
        
        # Flatten data for CSV
        flattened_data = []
        for station in stations:
            flat_record = {
                "station_id": station.get("id"),
                "dataset_id": station.get("dataset_id"),
                "latitude": station.get("latitude"),
                "longitude": station.get("longitude"),
                "location": station.get("location"),
                "installation_date": station.get("installation_date"),
                "temperature_avg": station.get("weather_data", {}).get("temperature_avg"),
                "precipitation_total": station.get("weather_data", {}).get("precipitation_total"),
                "land_use_category": station.get("land_use", {}).get("primary_category"),
                "population_density": station.get("population_data", {}).get("density_per_sqkm"),
                "risk_score": station.get("risk_score"),
                "risk_category": station.get("risk_category")
            }
            flattened_data.append(flat_record)
        
        # Convert to DataFrame and save as CSV
        df = pd.DataFrame(flattened_data)
        df.to_csv(output_path, index=False)
        
        logger.info(f"Saved final dataset with {len(flattened_data)} records to {output_path}")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to save final dataset: {e}")
        raise


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """
    Environmental Monitoring Network Pipeline
    Enrich station data with geocoding, weather, land-use, and demographic context,
    then compute environmental risk scores and save final dataset.
    """
    logger = get_run_logger()
    logger.info("Starting Environmental Monitoring Network Pipeline")
    
    # Execute pipeline steps in sequence
    step1_result = load_and_modify_stations()
    step2_result = geocode_stations(step1_result)
    step3_result = fetch_historical_weather(step2_result)
    step4_result = classify_land_use(step3_result)
    step5_result = fetch_population_density(step4_result)
    step6_result = calculate_risk_score(step5_result)
    step7_result = save_environmental_dataset(step6_result)
    
    logger.info(f"Pipeline completed successfully. Final output: {step7_result}")
    return step7_result


if __name__ == "__main__":
    # Schedule deployment would be configured via Prefect UI/CLI
    # Example: flow.deploy(name="env-monitoring-deployment", schedule=CronSchedule(cron="0 2 * * *"))
    environmental_monitoring_pipeline()