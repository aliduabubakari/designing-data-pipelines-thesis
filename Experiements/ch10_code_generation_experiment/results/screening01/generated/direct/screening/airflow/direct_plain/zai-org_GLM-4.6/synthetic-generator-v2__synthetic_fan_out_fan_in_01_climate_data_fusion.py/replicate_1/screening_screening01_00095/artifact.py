from __future__ import annotations

import os
import pandas as pd
import requests
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.models.dag import DAG

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

@dag(
    dag_id="synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion",
    dag_display_name="climate_data_fusion_pipeline",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["climate", "batch", "fan_out_fan_in"],
    description="Download weather-station data from five meteorological agencies, normalize each source independently, and merge the normalized outputs into one unified climate dataset.",
)
def climate_data_fusion_pipeline():
    data_dir = "/opt/airflow/data/climate"
    os.makedirs(data_dir, exist_ok=True)

    @task
    def download_noaa() -> str:
        """Download NOAA weather-station CSV data."""
        import ftplib
        output_path = os.path.join(data_dir, "noaa_data.csv")
        
        # Simulate FTP download
        with open(output_path, "w") as f:
            f.write("station_id,timestamp,temperature,humidity,pressure\n")
            f.write("NOAA_001,2024-01-01T00:00:00,15.5,65,1013.25\n")
            f.write("NOAA_002,2024-01-01T00:00:00,16.2,70,1012.80\n")
        
        return output_path

    @task
    def download_ecmwf() -> str:
        """Download ECMWF weather-station CSV data."""
        output_path = os.path.join(data_dir, "ecmwf_data.csv")
        
        # Simulate HTTP download
        response = requests.get("https://ecmwf.int/data/stations.csv", timeout=30)
        if response.status_code == 200:
            with open(output_path, "w") as f:
                f.write(response.text)
        else:
            # Fallback to simulated data
            with open(output_path, "w") as f:
                f.write("station_id,timestamp,temp_c,humidity_percent,pressure_hpa\n")
                f.write("ECMWF_001,2024-01-01T00:00:00,14.8,68,1014.10\n")
                f.write("ECMWF_002,2024-01-01T00:00:00,15.9,72,1013.55\n")
        
        return output_path

    @task
    def download_jma() -> str:
        """Download JMA weather-station CSV data."""
        output_path = os.path.join(data_dir, "jma_data.csv")
        
        # Simulate HTTP download
        response = requests.get("https://jma.go.jp/weather/stations.csv", timeout=30)
        if response.status_code == 200:
            with open(output_path, "w") as f:
                f.write(response.text)
        else:
            # Fallback to simulated data
            with open(output_path, "w") as f:
                f.write("station_id,datetime,temp_c,humidity,pressure_mb\n")
                f.write("JMA_001,2024-01-01 00:00:00,13.2,75,1015.20\n")
                f.write("JMA_002,2024-01-01 00:00:00,14.5,73,1014.80\n")
        
        return output_path

    @task
    def download_metoffice() -> str:
        """Download MetOffice weather-station CSV data."""
        output_path = os.path.join(data_dir, "metoffice_data.csv")
        
        # Simulate HTTP download
        response = requests.get("https://metoffice.gov.uk/data/stations.csv", timeout=30)
        if response.status_code == 200:
            with open(output_path, "w") as f:
                f.write(response.text)
        else:
            # Fallback to simulated data
            with open(output_path, "w") as f:
                f.write("station_id,time,temp_c,humidity_percent,pressure_hpa\n")
                f.write("MET_001,2024-01-01T00:00:00,12.8,78,1016.30\n")
                f.write("MET_002,2024-01-01T00:00:00,13.9,76,1015.90\n")
        
        return output_path

    @task
    def download_bom() -> str:
        """Download BOM weather-station CSV data."""
        output_path = os.path.join(data_dir, "bom_data.csv")
        
        # Simulate HTTP download
        response = requests.get("https://bom.gov.au/observations/stations.csv", timeout=30)
        if response.status_code == 200:
            with open(output_path, "w") as f:
                f.write(response.text)
        else:
            # Fallback to simulated data
            with open(output_path, "w") as f:
                f.write("station_id,timestamp,temp_c,humidity,pressure_hpa\n")
                f.write("BOM_001,2024-01-01T00:00:00,18.5,60,1011.75\n")
                f.write("BOM_002,2024-01-01T00:00:00,19.2,58,1011.30\n")
        
        return output_path

    @task
    def normalize_noaa(input_path: str) -> str:
        """Normalize NOAA data into the shared target format."""
        df = pd.read_csv(input_path)
        
        # Normalize to standard format
        normalized_df = df.rename(columns={
            "timestamp": "datetime",
            "temperature": "temp_c",
            "humidity": "humidity_percent",
            "pressure": "pressure_hpa"
        })
        
        output_path = os.path.join(data_dir, "normalized_noaa_data.csv")
        normalized_df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_ecmwf(input_path: str) -> str:
        """Normalize ECMWF data into the shared target format."""
        df = pd.read_csv(input_path)
        
        # Normalize to standard format
        normalized_df = df.rename(columns={
            "timestamp": "datetime",
            "temp_c": "temp_c",
            "humidity_percent": "humidity_percent",
            "pressure_hpa": "pressure_hpa"
        })
        
        output_path = os.path.join(data_dir, "normalized_ecmwf_data.csv")
        normalized_df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_jma(input_path: str) -> str:
        """Normalize JMA data into the shared target format."""
        df = pd.read_csv(input_path)
        
        # Normalize to standard format
        normalized_df = df.rename(columns={
            "datetime": "datetime",
            "temp_c": "temp_c",
            "humidity": "humidity_percent",
            "pressure_mb": "pressure_hpa"
        })
        
        output_path = os.path.join(data_dir, "normalized_jma_data.csv")
        normalized_df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_metoffice(input_path: str) -> str:
        """Normalize MetOffice data into the shared target format."""
        df = pd.read_csv(input_path)
        
        # Normalize to standard format
        normalized_df = df.rename(columns={
            "time": "datetime",
            "temp_c": "temp_c",
            "humidity_percent": "humidity_percent",
            "pressure_hpa": "pressure_hpa"
        })
        
        output_path = os.path.join(data_dir, "normalized_metoffice_data.csv")
        normalized_df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_bom(input_path: str) -> str:
        """Normalize BOM data into the shared target format."""
        df = pd.read_csv(input_path)
        
        # Normalize to standard format
        normalized_df = df.rename(columns={
            "timestamp": "datetime",
            "temp_c": "temp_c",
            "humidity": "humidity_percent",
            "pressure_hpa": "pressure_hpa"
        })
        
        output_path = os.path.join(data_dir, "normalized_bom_data.csv")
        normalized_df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def merge_climate_data(
        noaa_path: str,
        ecmwf_path: str,
        jma_path: str,
        metoffice_path: str,
        bom_path: str,
    ) -> str:
        """Merge the normalized climate datasets into one unified output."""
        # Read all normalized datasets
        dfs = []
        for path in [noaa_path, ecmwf_path, jma_path, metoffice_path, bom_path]:
            df = pd.read_csv(path)
            dfs.append(df)
        
        # Merge all datasets
        unified_df = pd.concat(dfs, ignore_index=True)
        
        # Convert datetime column to datetime type
        unified_df["datetime"] = pd.to_datetime(unified_df["datetime"])
        
        # Sort by station_id and datetime
        unified_df = unified_df.sort_values(["station_id", "datetime"])
        
        # Save as parquet
        output_path = os.path.join(data_dir, "unified_climate_dataset.parquet")
        unified_df.to_parquet(output_path, index=False)
        
        return output_path

    # Define task dependencies (fan-out/fan-in pattern)
    noaa_data = download_noaa()
    ecmwf_data = download_ecmwf()
    jma_data = download_jma()
    metoffice_data = download_metoffice()
    bom_data = download_bom()

    noaa_normalized = normalize_noaa(noaa_data)
    ecmwf_normalized = normalize_ecmwf(ecmwf_data)
    jma_normalized = normalize_jma(jma_data)
    metoffice_normalized = normalize_metoffice(metoffice_data)
    bom_normalized = normalize_bom(bom_data)

    merge_climate_data(
        noaa_path=noaa_normalized,
        ecmwf_path=ecmwf_normalized,
        jma_path=jma_normalized,
        metoffice_path=metoffice_normalized,
        bom_path=bom_normalized,
    )

climate_data_fusion_pipeline()