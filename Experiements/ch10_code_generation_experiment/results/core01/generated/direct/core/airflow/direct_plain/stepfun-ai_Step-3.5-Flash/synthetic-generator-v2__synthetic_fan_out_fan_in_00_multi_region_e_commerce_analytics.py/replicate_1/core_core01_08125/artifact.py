from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
import os
import pandas as pd
import logging

# Default arguments for the DAG
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1)
}

# Define the DAG
with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Multi-Region E-Commerce Analytics Pipeline',
    tags=['ecommerce', 'analytics', 'fan-out-fan-in']
) as dag:

    # Task: start_pipeline (DummyOperator to mark pipeline start)
    start_pipeline = DummyOperator(
        task_id='start_pipeline'
    )

    # Task: ingest_us_east
    def ingest_us_east(**context):
        """Ingest sales data for US-East region from regional database."""
        logging.info("Ingesting US-East regional sales data")
        # Simulate database read - in production, use actual DB connection
        region = 'US-East'
        # Create dummy sales data
        data = {
            'order_id': [1, 2, 3],
            'amount': [100, 200, 150],
            'currency': ['USD', 'USD', 'USD']
        }
        df = pd.DataFrame(data)
        # Write to file (simulate output artifact)
        output_file = f"/tmp/sales_data_US-East.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"US-East data written to {output_file}")
        # Push file path to XCom for downstream tasks
        context['ti'].xcom_push(key='ingested_file', value=output_file)
        return output_file

    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_us_east,
        provide_context=True
    )

    # Task: ingest_us_west
    def ingest_us_west(**context):
        """Ingest sales data for US-West region from regional database."""
        logging.info("Ingesting US-West regional sales data")
        region = 'US-West'
        data = {
            'order_id': [4, 5, 6],
            'amount': [300, 250, 175],
            'currency': ['USD', 'USD', 'USD']
        }
        df = pd.DataFrame(data)
        output_file = f"/tmp/sales_data_US-West.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"US-West data written to {output_file}")
        context['ti'].xcom_push(key='ingested_file', value=output_file)
        return output_file

    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_us_west,
        provide_context=True
    )

    # Task: ingest_eu
    def ingest_eu(**context):
        """Ingest sales data for EU region from regional database."""
        logging.info("Ingesting EU regional sales data")
        region = 'EU'
        data = {
            'order_id': [7, 8, 9],
            'amount': [120, 180, 220],
            'currency': ['EUR', 'EUR', 'GBP']
        }
        df = pd.DataFrame(data)
        output_file = f"/tmp/sales_data_EU.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"EU data written to {output_file}")
        context['ti'].xcom_push(key='ingested_file', value=output_file)
        return output_file

    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_eu,
        provide_context=True
    )

    # Task: ingest_apac
    def ingest_apac(**context):
        """Ingest sales data for APAC region from regional database."""
        logging.info("Ingesting APAC regional sales data")
        region = 'APAC'
        data = {
            'order_id': [10, 11, 12],
            'amount': [90, 110, 130],
            'currency': ['JPY', 'AUD', 'SGD']
        }
        df = pd.DataFrame(data)
        output_file = f"/tmp/sales_data_APAC.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"APAC data written to {output_file}")
        context['ti'].xcom_push(key='ingested_file', value=output_file)
        return output_file

    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_apac,
        provide_context=True
    )

    # Task: convert_currency_us_east
    def convert_currency_us_east(**context):
        """Convert US-East sales data to USD (already USD, but simulate conversion)."""
        logging.info("Converting US-East data to USD")
        # Pull ingested file path from XCom
        ti = context['ti']
        ingested_file = ti.xcom_pull(task_ids='ingest_us_east', key='ingested_file')
        if not ingested_file or not os.path.exists(ingested_file):
            raise FileNotFoundError(f"Ingested file not found: {ingested_file}")
        
        df = pd.read_csv(ingested_file)
        # Simulate currency conversion (if not USD, convert; here all are USD)
        # In production, would use exchange rates
        df['amount_usd'] = df['amount']  # already USD
        output_file = f"/tmp/converted_data_US-East.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"Converted US-East data written to {output_file}")
        ti.xcom_push(key='converted_file', value=output_file)
        return output_file

    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency_us_east,
        provide_context=True
    )

    # Task: convert_currency_us_west
    def convert_currency_us_west(**context):
        """Convert US-West sales data to USD (already USD)."""
        logging.info("Converting US-West data to USD")
        ti = context['ti']
        ingested_file = ti.xcom_pull(task_ids='ingest_us_west', key='ingested_file')
        if not ingested_file or not os.path.exists(ingested_file):
            raise FileNotFoundError(f"Ingested file not found: {ingested_file}")
        
        df = pd.read_csv(ingested_file)
        df['amount_usd'] = df['amount']  # already USD
        output_file = f"/tmp/converted_data_US-West.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"Converted US-West data written to {output_file}")
        ti.xcom_push(key='converted_file', value=output_file)
        return output_file

    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency_us_west,
        provide_context=True
    )

    # Task: convert_currency_eu
    def convert_currency_eu(**context):
        """Convert EU sales data to USD (simulate conversion from EUR/GBP)."""
        logging.info("Converting EU data to USD")
        ti = context['ti']
        ingested_file = ti.xcom_pull(task_ids='ingest_eu', key='ingested_file')
        if not ingested_file or not os.path.exists(ingested_file):
            raise FileNotFoundError(f"Ingested file not found: {ingested_file}")
        
        df = pd.read_csv(ingested_file)
        # Simulate conversion: EUR->USD (0.92), GBP->USD (1.27)
        conversion_rates = {'EUR': 0.92, 'GBP': 1.27}
        df['amount_usd'] = df.apply(
            lambda row: row['amount'] * conversion_rates.get(row['currency'], 1.0),
            axis=1
        )
        output_file = f"/tmp/converted_data_EU.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"Converted EU data written to {output_file}")
        ti.xcom_push(key='converted_file', value=output_file)
        return output_file

    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency_eu,
        provide_context=True
    )

    # Task: convert_currency_apac
    def convert_currency_apac(**context):
        """Convert APAC sales data to USD (simulate conversion from JPY/AUD/SGD)."""
        logging.info("Converting APAC data to USD")
        ti = context['ti']
        ingested_file = ti.xcom_pull(task_ids='ingest_apac', key='ingested_file')
        if not ingested_file or not os.path.exists(ingested_file):
            raise FileNotFoundError(f"Ingested file not found: {ingested_file}")
        
        df = pd.read_csv(ingested_file)
        # Simulate conversion: JPY->USD (0.0067), AUD->USD (0.65), SGD->USD (0.74)
        conversion_rates = {'JPY': 0.0067, 'AUD': 0.65, 'SGD': 0.74}
        df['amount_usd'] = df.apply(
            lambda row: row['amount'] * conversion_rates.get(row['currency'], 1.0),
            axis=1
        )
        output_file = f"/tmp/converted_data_APAC.csv"
        df.to_csv(output_file, index=False)
        logging.info(f"Converted APAC data written to {output_file}")
        ti.xcom_push(key='converted_file', value=output_file)
        return output_file

    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency_apac,
        provide_context=True
    )

    # Task: aggregate_global_revenue
    def aggregate_global_revenue(**context):
        """Aggregate all converted regional datasets into one global report."""
        logging.info("Aggregating global revenue report")
        ti = context['ti']
        
        # Pull converted file paths from all convert tasks
        converted_files = []
        for region in ['us_east', 'us_west', 'eu', 'apac']:
            task_id = f'convert_currency_{region}'
            file_path = ti.xcom_pull(task_ids=task_id, key='converted_file')
            if file_path and os.path.exists(file_path):
                converted_files.append(file_path)
            else:
                logging.warning(f"Converted file for {region} not found: {file_path}")
        
        if len(converted_files) < 4:
            raise ValueError(f"Expected 4 converted files, found {len(converted_files)}")
        
        # Read and concatenate all data
        dfs = [pd.read_csv(f) for f in converted_files]
        combined_df = pd.concat(dfs, ignore_index=True)
        
        # Calculate global revenue
        global_revenue = combined_df['amount_usd'].sum()
        logging.info(f"Global revenue (USD): {global_revenue}")
        
        # Create final report
        report_date = context['ds']  # execution date
        report_df = pd.DataFrame({
            'date': [report_date],
            'global_revenue_usd': [global_revenue],
            'regions_aggregated': [len(converted_files)]
        })
        
        output_file = f"/tmp/global_revenue_report_{report_date}.csv"
        report_df.to_csv(output_file, index=False)
        logging.info(f"Global revenue report written to {output_file}")
        ti.xcom_push(key='report_file', value=output_file)
        return output_file

    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
        provide_context=True
    )

    # Task: end_pipeline (DummyOperator to mark pipeline end)
    end_pipeline = DummyOperator(
        task_id='end_pipeline'
    )

    # Define dependencies
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac

    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue

    aggregate_global_revenue >> end_pipeline