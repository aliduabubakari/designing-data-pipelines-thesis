from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def download_noaa():
    with open("noaa_data.csv", "w") as f:
        f.write("station_id,temperature,timestamp\n")
    print("Downloaded NOAA weather-station data.")


def download_ecmwf():
    with open("ecmwf_data.csv", "w") as f:
        f.write("station_id,temperature,timestamp\n")
    print("Downloaded ECMWF weather-station data.")


def download_jma():
    with open("jma_data.csv", "w") as f:
        f.write("station_id,temperature,timestamp\n")
    print("Downloaded JMA weather-station data.")


def download_metoffice():
    with open("metoffice_data.csv", "w") as f:
        f.write("station_id,temperature,timestamp\n")
    print("Downloaded MetOffice weather-station data.")


def download_bom():
    with open("bom_data.csv", "w") as f:
        f.write("station_id,temperature,timestamp\n")
    print("Downloaded BOM weather-station data.")


def normalize_noaa():
    with open("normalized_noaa_data.csv", "w") as f:
        f.write("station_id,temp_c,ts\n")
    print("Normalized NOAA data.")


def normalize_ecmwf():
    with open("normalized_ecmwf_data.csv", "w") as f:
        f.write("station_id,temp_c,ts\n")
    print("Normalized ECMWF data.")


def normalize_jma():
    with open("normalized_jma_data.csv", "w") as f:
        f.write("station_id,temp_c,ts\n")
    print("Normalized JMA data.")


def normalize_metoffice():
    with open("normalized_metoffice_data.csv", "w") as f:
        f.write("station_id,temp_c,ts\n")
    print("Normalized MetOffice data.")


def normalize_bom():
    with open("normalized_bom_data.csv", "w") as f:
        f.write("station_id,temp_c,ts\n")
    print("Normalized BOM data.")


def merge_climate_data():
    with open("unified_climate_dataset.parquet", "wb") as f:
        f.write(b"dummy_parquet_data")
    print("Merged normalized datasets into unified climate dataset.")


default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
    "timezone": "UTC",
}

with DAG(
    dag_id="climate_data_fusion_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["climate", "fan_out_fan_in"],
) as dag:

    t_download_noaa = PythonOperator(
        task_id="download_noaa",
        python_callable=download_noaa,
    )
    t_download_ecmwf = PythonOperator(
        task_id="download_ecmwf",
        python_callable=download_ecmwf,
    )
    t_download_jma = PythonOperator(
        task_id="download_jma",
        python_callable=download_jma,
    )
    t_download_metoffice = PythonOperator(
        task_id="download_metoffice",
        python_callable=download_metoffice,
    )
    t_download_bom = PythonOperator(
        task_id="download_bom",
        python_callable=download_bom,
    )

    t_normalize_noaa = PythonOperator(
        task_id="normalize_noaa",
        python_callable=normalize_noaa,
    )
    t_normalize_ecmwf = PythonOperator(
        task_id="normalize_ecmwf",
        python_callable=normalize_ecmwf,
    )
    t_normalize_jma = PythonOperator(
        task_id="normalize_jma",
        python_callable=normalize_jma,
    )
    t_normalize_metoffice = PythonOperator(
        task_id="normalize_metoffice",
        python_callable=normalize_metoffice,
    )
    t_normalize_bom = PythonOperator(
        task_id="normalize_bom",
        python_callable=normalize_bom,
    )

    t_merge_climate_data = PythonOperator(
        task_id="merge_climate_data",
        python_callable=merge_climate_data,
    )

    t_download_noaa >> t_normalize_noaa
    t_download_ecmwf >> t_normalize_ecmwf
    t_download_jma >> t_normalize_jma
    t_download_metoffice >> t_normalize_metoffice
    t_download_bom >> t_normalize_bom

    t_normalize_noaa >> t_merge_climate_data
    t_normalize_ecmwf >> t_merge_climate_data
    t_normalize_jma >> t_merge_climate_data
    t_normalize_metoffice >> t_merge_climate_data
    t_normalize_bom >> t_merge_climate_data