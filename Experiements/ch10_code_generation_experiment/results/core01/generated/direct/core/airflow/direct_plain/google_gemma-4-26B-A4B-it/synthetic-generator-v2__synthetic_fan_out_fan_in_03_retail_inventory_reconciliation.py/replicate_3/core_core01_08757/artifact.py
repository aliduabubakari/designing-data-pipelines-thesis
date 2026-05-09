from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'retail_ops',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_warehouse_csv(warehouse_name: str):
    """Simulates fetching a CSV from a warehouse management system."""
    logging.info(f"Fetching {warehouse_name} warehouse inventory CSV...")
    # In a real scenario, this would involve an HTTP request or SFTP transfer
    output_file = f"warehouse_{warehouse_name}_inventory.csv"
    logging.info(f"Successfully created {output_file}")
    return output_file

def normalize_skus(warehouse_name: str):
    """Simulates normalizing SKU formats in the CSV."""
    input_file = f"warehouse_{warehouse_name}_inventory.csv"
    output_file = f"normalized_{warehouse_name}_inventory.csv"
    logging.info(f"Normalizing SKUs in {input_file}...")
    # Logic to read input_file and write to output_file would go here
    logging.info(f"Successfully created {output_file}")
    return output_file

def reconcile_inventories():
    """Compares all normalized inventories and detects discrepancies."""
    inputs = [
        "normalized_north_inventory.csv",
        "normalized_south_inventory.csv",
        "normalized_east_inventory.csv",
        "normalized_west_inventory.csv"
    ]
    logging.info(f"Reconciling inventories using: {inputs}")
    output_file = "inventory_discrepancies_report.csv"
    # Logic to compare files would go here
    logging.info(f"Discrepancies detected. Report generated: {output_file}")
    return output_file

def generate_report(discrepancy_report: str):
    """Generates the final PDF report."""
    logging.info(f"Generating final report based on {discrepancy_report}...")
    final_output = "retail_inventory_reconciliation_final.pdf"
    # Logic to generate PDF would go here
    logging.info(f"Final report ready: {final_output}")
    return final_output

with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from four warehouses, normalize SKUs, and reconcile discrepancies.',
    schedule_interval=None,
    catchup=False,
    tags=['retail', 'inventory', 'fan_out_fan_in'],
) as dag:

    # --- North Warehouse Branch ---
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'north'},
    )

    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'north'},
    )

    # --- South Warehouse Branch ---
    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'south'},
    )

    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'south'},
    )

    # --- East Warehouse Branch ---
    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'east'},
    )

    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'east'},
    )

    # --- West Warehouse Branch ---
    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'west'},
    )

    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'west'},
    )

    # --- Fan-In: Reconciliation ---
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_inventories,
    )

    # --- Final Step ---
    generate_final_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_report,
        op_kwargs={'discrepancy_report': 'inventory_discrepancies_report.csv'},
    )

    # --- Dependency Mapping (Fan-out / Fan-in) ---
    
    # North flow
    fetch_north >> normalize_north >> reconcile

    # South flow
    fetch_south >> normalize_south >> reconcile

    # East flow
    fetch_east >> normalize_east >> reconcile

    # West flow
    fetch_west >> normalize_west >> reconcile

    # Final step
    reconcile >> generate_final_report