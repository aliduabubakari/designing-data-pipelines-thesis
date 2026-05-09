from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import pandas as pd
import logging

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="climate_data_fusion_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["climate", "fusion", "benchmark"],
) as dag:

    def download_noaa():
        logger.info("Downloading NOAA data from FTP...")
        response = requests.get("ftp://noaa.gov/weather/stations.csv")
        response.raise_for_status()
        with open("noaa_data.csv", "wb") as f:
            f.write(response.content)
        logger.info("NOAA data saved to noaa_data.csv")

    def download_ecmwf():
        logger.info("Downloading ECMWF data...")
        response = requests.get("https://ecmwf.int/data/stations.csv")
        response.raise_for_status()
        with open("ecmwf_data.csv", "wb") as f:
            f.write(response.content)
        logger.info("ECMWF data saved to ecmwf_data.csv")

    def download_jma():
        logger.info("Downloading JMA data...")
        response = requests.get("https://jma.go.jp/weather/stations.csv")
        response.raise_for_status()
        with open("jma_data.csv", "wb") as f:
            f.write(response.content)
        logger.info("JMA data saved to jma_data.csv")

    def download_metoffice():
        logger.info("Downloading MetOffice data...")
        response = requests.get("https://metoffice.gov.uk/data/stations.csv")
        response.raise_for_status()
        with open("metoffice_data.csv", "wb") as f:
            f.write(response.content)
        logger.info("MetOffice data saved to metoffice_data.csv")

    def download_bom():
        logger.info("Downloading BOM data...")
        response = requests.get("https://bom.gov.au/observations/stations.csv")
        response.raise_for_status()
        with open("bom_data.csv", "wb") as f:
            f.write(response.content)
        logger.info("BOM data saved to bom_data.csv")

    def normalize_noaa():
        logger.info("Normalizing NOAA data...")
        df = pd.read_csv("noaa_data.csv")
        df["source"] = "noaa"
        df.to_csv("normalized_noaa_data.csv", index=False)
        logger.info("NOAA data normalized.")

    def normalize_ecmwf():
        logger.info("Normalizing ECMWF data...")
        df = pd.read_csv("ecmwf_data.csv")
        df["source"] = "ecmwf"
        df.to_csv("normalized_ecmwf_data.csv", index=False)
        logger.info("ECMWF data normalized.")

    def normalize_jma():
        logger.info("Normalizing JMA data...")
        df = pd.read_csv("jma_data.csv")
        df["source"] = "jma"
        df.to_csv("normalized_jma_data.csv", index=False)
        logger.info("JMA data normalized.")

    def normalize_metoffice():
        logger.info("Normalizing MetOffice data...")
        df = pd.read_csv("metoffice_data.csv")
        df["source"] = "metoffice"
        df.to_csv("normalized_metoffice_data.csv", index=False)
        logger.info("MetOffice data normalized.")

    def normalize_bom():
        logger.info("Normalizing BOM data...")
        df = pd.read_csv("bom_data.csv")
        df["source"] = "bom"
        df.to_csv("normalized_bom_data.csv", index=False)
        logger.info("BOM data normalized.")

    def merge_climate_data():
        logger.info("Merging normalized climate datasets...")
        dfs = [
            pd.read_csv("normalized_noaa_data.csv"),
            pd.read_csv("normalized_ecmwf_data.csv"),
            pd.read_csv("normalized_jma_data.csv"),
            pd.read_csv("normalized_metoffice_data.csv"),
            pd.read_csv("normalized_bom_data.csv"),
        ]
        merged_df = pd.concat(dfs, ignore_index=True)
        merged_df.to_parquet("unified_climate_dataset.parquet", index=False)
        logger.info("Unified climate dataset created.")

    # Define tasks
    t_download_noaa = PythonOperator(task_id="download_noaa", python_callable=download_noaa)
    t_download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=download_ecmwf)
    t_download_jma = PythonOperator(task_id="download_jma", python_callable=download_jma)
    t_download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=download_metoffice)
    t_download_bom = PythonOperator(task_id="download_bom", python_callable=download_bom)

    t_normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=normalize_noaa)
    t_normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=normalize_ecmwf)
    t_normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=normalize_jma)
    t_normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=normalize_metoffice)
    t_normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=normalize_bom)

    t_merge = PythonOperator(task_id="merge_climate_data", python_callable=merge_climate_data)

    # Define dependencies
    t_download_noaa >> t_normalize_noaa >> t_merge
    t_download_ecmwf >> t_normalize_ecmwf >> t_merge
    t_download_jma >> t_normalize_jma >> t_merge
    t_download_metoffice >> t_normalize_metoffice >> t_merge
    t_download_bom >> t_normalize_bom >> t_merge