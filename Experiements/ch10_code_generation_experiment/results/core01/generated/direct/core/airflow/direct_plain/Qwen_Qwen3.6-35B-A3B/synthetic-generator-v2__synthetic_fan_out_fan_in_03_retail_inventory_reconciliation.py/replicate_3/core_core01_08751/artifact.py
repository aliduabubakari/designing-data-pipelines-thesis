from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

logger = logging.getLogger(__name__)

def fetch_north_warehouse_csv(**kwargs):
    logger.info("Fetching north warehouse inventory CSV from WMS...")
    # In production, this would download or query warehouse_north_inventory.csv
    return "warehouse_north_inventory.csv"

def fetch_south_warehouse_csv(**kwargs):
    logger.info("Fetching south warehouse inventory CSV from WMS...")
    return "warehouse_south_inventory.csv"

def fetch_east_warehouse_csv(**kwargs):
    logger.info("Fetching east warehouse inventory CSV from WMS...")
    return "warehouse_east_inventory.csv"

def fetch_west_warehouse_csv(**kwargs):
    logger.info("Fetching west warehouse inventory CSV from WMS...")
    return "warehouse_west_inventory.csv"

def normalize_north_skus(**kwargs):
    logger.info("Normalizing SKU formats for north warehouse...")
    # Reads warehouse_north_inventory.csv, normalizes, writes normalized_north_inventory.csv
    return "normalized_north_inventory.csv"

def normalize_south_skus(**kwargs):
    logger.info("Normalizing SKU formats for south warehouse...")
    return "normalized_south_inventory.csv"

def normalize_east_skus(**kwargs):
    logger.info("Normalizing SKU formats for east warehouse...")
    return "normalized_east_inventory.csv"

def normalize_west_skus(**kwargs):
    logger.info("Normalizing SKU formats for west warehouse...")
    return "normalized_west_inventory.csv"

def reconcile_all_inventories(**kwargs):
    logger.info("Reconciling all normalized inventories and detecting discrepancies...")
    # Reads all normalized CSVs, compares, writes inventory_discrepancies_report.csv
    return "inventory_discrepancies_report.csv"

def generate_final_report(**kwargs):
    logger.info("Generating final reconciliation report and recommendations...")
    # Reads discrepancies report, generates retail_inventory_reconciliation_final.pdf
    return "retail_inventory_reconciliation_final.pdf"

default_args = {
    'owner': 'data_engineering',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation'],
    description='Fetch inventory extracts from four warehouses, normalize SKU formats, reconcile discrepancies, and generate reports.',
) as dag:
    # Fetch tasks
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_north_warehouse_csv,
    )
    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_south_warehouse_csv,
    )
    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_east_warehouse_csv,
    )
    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_west_warehouse_csv,
    )

    # Normalize tasks
    norm_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_north_skus,
    )
    norm_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_south_skus,
    )
    norm_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_east_skus,
    )
    norm_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_west_skus,
    )

    # Reconciliation & Reporting
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )
    final_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )

    # Fan-out dependencies
    fetch_north >> norm_north
    fetch_south >> norm_south
    fetch_east >> norm_east
    fetch_west >> norm_west

    # Fan-in dependencies
    norm_north >> reconcile
    norm_south >> reconcile
    norm_east >> reconcile
    norm_west >> reconcile

    # Final step
    reconcile >> final_report