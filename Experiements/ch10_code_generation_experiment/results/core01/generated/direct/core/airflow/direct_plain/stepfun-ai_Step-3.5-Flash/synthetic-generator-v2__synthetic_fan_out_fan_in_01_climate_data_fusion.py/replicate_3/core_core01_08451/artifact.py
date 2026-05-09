from datetime import datetime, timedelta
from urllib.request import urlopen
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator


def download_data(url: str, output_file: str, **context):
    with urlopen(url) as response:
        data = response.read()
        with open(output_file, 'wb') as f:
            f.write(data)


def normalize_data(input_file: str, output_file: str, **context):
    df = pd.read_csv(input_file)
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    df.to_csv(output_file, index=False)


def merge_climate_data(
    noaa_file: str,
    ecmwf_file: str,
    jma_file: str,
    metoffice_file: str,
    bom_file: str,
    output_file: str,
    **context
):
    dfs = []
    for file in [noaa_file, ecmwf_file, jma_file, metoffice_file, bom_file]:
        df = pd.read_csv(file)
        dfs.append(df)
    merged = pd.concat(dfs, ignore_index=True)
    merged.to_parquet(output_file, index=False)


default_args = {
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    'climate_data_fusion_pipeline',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Climate Data Fusion Pipeline',
    tags=['climate', 'data-fusion'],
) as dag:

    download_noaa = PythonOperator(
        task_id='download_noaa',
        python_callable=download_data,
        op_kwargs={
            'url': 'ftp://noaa.gov/weather/stations.csv',
            'output_file': 'noaa_data.csv',
        },
    )

    download_ecmwf = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_data,
        op_kwargs={
            'url': 'https://ecmwf.int/data/stations.csv',
            'output_file': 'ecmwf_data.csv',
        },
    )

    download_jma = PythonOperator(
        task_id='download_jma',
        python_callable=download_data,
        op_kwargs={
            'url': 'https://jma.go.jp/weather/stations.csv',
            'output_file': 'jma_data.csv',
        },
    )

    download_metoffice = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_data,
        op_kwargs={
            'url': 'https://metoffice.gov.uk/data/stations.csv',
            'output_file': 'metoffice_data.csv',
        },
    )

    download_bom = PythonOperator(
        task_id='download_bom',
        python_callable=download_data,
        op_kwargs={
            'url': 'https://bom.gov.au/observations/stations.csv',
            'output_file': 'bom_data.csv',
        },
    )

    normalize_noaa = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_data,
        op_kwargs={
            'input_file': 'noaa_data.csv',
            'output_file': 'normalized_noaa_data.csv',
        },
    )

    normalize_ecmwf = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_data,
        op_kwargs={
            'input_file': 'ecmwf_data.csv',
            'output_file': 'normalized_ecmwf_data.csv',
        },
    )

    normalize_jma = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_data,
        op_kwargs={
            'input_file': 'jma_data.csv',
            'output_file': 'normalized_jma_data.csv',
        },
    )

    normalize_metoffice = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_data,
        op_kwargs={
            'input_file': 'metoffice_data.csv',
            'output_file': 'normalized_metoffice_data.csv',
        },
    )

    normalize_bom = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_data,
        op_kwargs={
            'input_file': 'bom_data.csv',
            'output_file': 'normalized_bom_data.csv',
        },
    )

    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
        op_kwargs={
            'noaa_file': 'normalized_noaa_data.csv',
            'ecmwf_file': 'normalized_ecmwf_data.csv',
            'jma_file': 'normalized_jma_data.csv',
            'metoffice_file': 'normalized_metoffice_data.csv',
            'bom_file': 'normalized_bom_data.csv',
            'output_file': 'unified_climate_dataset.parquet',
        },
    )

    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom

    normalize_noaa >> merge_climate_data
    normalize_ecmwf >> merge_climate_data
    normalize_jma >> merge_climate_data
    normalize_metoffice >> merge_climate_data
    normalize_bom >> merge_climate_data