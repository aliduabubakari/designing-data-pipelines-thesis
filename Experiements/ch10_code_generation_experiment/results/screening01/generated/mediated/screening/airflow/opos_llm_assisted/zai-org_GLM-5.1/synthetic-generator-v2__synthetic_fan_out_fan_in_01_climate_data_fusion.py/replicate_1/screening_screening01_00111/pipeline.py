from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        
        url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        
        with urllib.request.urlopen(url) as response:
            content = response.read()
        
        with open(output_path, "wb") as out_file:
            out_file.write(content)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        
        url = "https://ecmwf.int/data/stations.csv"
        output_path = "ecmwf_data.csv"
        
        with urllib.request.urlopen(url) as response:
            with open(output_path, "wb") as out_file:
                out_file.write(response.read())
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        
        url = "https://jma.go.jp/weather/stations.csv"
        output_path = "jma_data.csv"
        
        with urllib.request.urlopen(url, timeout=30) as response:
            data = response.read()
        
        with open(output_path, "wb") as f:
            f.write(data)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = "metoffice_data.csv"
        with urllib.request.urlopen(url) as response:
            content = response.read()
        with open(output_path, "wb") as f:
            f.write(content)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        urllib.request.urlretrieve('ftp://noaa.gov/weather/stations.csv', 'noaa_data.csv')
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        import os
        
        INPUT_PATH = "bom_data.csv"
        OUTPUT_PATH = "normalized_bom_data.csv"
        
        df = pd.read_csv(INPUT_PATH)
        
        COLUMN_MAP = {
            "Station": "station_id",
            "Date": "date",
            "Minimum temperature (°C)": "temp_min_c",
            "Maximum temperature (°C)": "temp_max_c",
            "Rainfall (mm)": "rainfall_mm",
            "Evaporation (mm)": "evaporation_mm",
            "Sunshine (hours)": "sunshine_hours",
            "Direction of maximum gust": "max_gust_direction",
            "Speed of maximum gust (km/h)": "max_gust_speed_kmh",
        }
        
        existing_map = {k: v for k, v in COLUMN_MAP.items() if k in df.columns}
        df = df.rename(columns=existing_map)
        
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
        
        numeric_cols = [c for c in ["temp_min_c", "temp_max_c", "rainfall_mm", "evaporation_mm", "sunshine_hours", "max_gust_speed_kmh"] if c in df.columns]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        
        df = df.dropna(how="all")
        
        df.to_csv(OUTPUT_PATH, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        
        df = pd.read_csv('ecmwf_data.csv')
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        df.to_csv('normalized_ecmwf_data.csv', index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        
        df = pd.read_csv("jma_data.csv")
        
        column_map = {
            "station_id": "station_id",
            "観測所番号": "station_id",
            "date": "date",
            "年月日": "date",
            "temp_avg": "temperature_avg_c",
            "平均気温": "temperature_avg_c",
            "temp_max": "temperature_max_c",
            "最高気温": "temperature_max_c",
            "temp_min": "temperature_min_c",
            "最低気温": "temperature_min_c",
            "precipitation": "precipitation_mm",
            "降水量": "precipitation_mm",
            "wind_speed": "wind_speed_mps",
            "平均風速": "wind_speed_mps",
            "humidity": "humidity_pct",
            "相対湿度": "humidity_pct",
        }
        
        df = df.rename(columns={k: v for k, v in column_map.items() if k in df.columns})
        
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
        
        df = df.dropna(subset=["date"])
        
        df.to_csv("normalized_jma_data.csv", index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        
        df = pd.read_csv("metoffice_data.csv")
        
        column_map = {
            "Station Name": "station_name",
            "Stationname": "station_name",
            "Date": "date",
            "Year": "year",
            "Month": "month",
            "Tmax": "temp_max_c",
            "Tmin": "temp_min_c",
            "Tmean": "temp_mean_c",
            "AF": "air_frost_days",
            "Rain": "rainfall_mm",
            "Rainfall": "rainfall_mm",
            "Sun": "sunshine_hours",
            "Sunshine": "sunshine_hours",
            "Wind": "wind_speed_kph",
            "WindSpeed": "wind_speed_kph",
        }
        
        df.columns = [column_map.get(c, c.strip().lower().replace(" ", "_").replace("-", "_")) for c in df.columns]
        
        if "date" not in df.columns and "year" in df.columns and "month" in df.columns:
            df["date"] = pd.to_datetime(
                df["year"].astype(str) + "-" + df["month"].astype(str) + "-01",
                errors="coerce",
            )
        
        numeric_cols = [
            "temp_max_c", "temp_min_c", "temp_mean_c",
            "air_frost_days", "rainfall_mm", "sunshine_hours", "wind_speed_kph",
        ]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        
        ordered = [c for c in ["station_name", "date", "year", "month"] + numeric_cols if c in df.columns]
        df = df[[c for c in ordered if c in df.columns] + [c for c in df.columns if c not in ordered]]
        
        df.to_csv("normalized_metoffice_data.csv", index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        df = pd.read_csv('noaa_data.csv')
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        df.to_csv('normalized_noaa_data.csv', index=False)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        
        noaa_df = pd.read_csv("normalized_noaa_data.csv")
        ecmwf_df = pd.read_csv("normalized_ecmwf_data.csv")
        jma_df = pd.read_csv("normalized_jma_data.csv")
        metoffice_df = pd.read_csv("normalized_metoffice_data.csv")
        bom_df = pd.read_csv("normalized_bom_data.csv")
        
        unified_df = pd.concat([noaa_df, ecmwf_df, jma_df, metoffice_df, bom_df], ignore_index=True)
        unified_df.to_parquet("unified_climate_dataset.parquet")
    merge_climate_data = PythonOperator(task_id="merge_climate_data", python_callable=_fn_merge_climate_data, retries=2, retry_delay=timedelta(seconds=300))

    download_bom >> normalize_bom
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_noaa >> normalize_noaa
    normalize_bom >> merge_climate_data
    normalize_ecmwf >> merge_climate_data
    normalize_jma >> merge_climate_data
    normalize_metoffice >> merge_climate_data
    normalize_noaa >> merge_climate_data
