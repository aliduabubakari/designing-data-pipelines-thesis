from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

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
    print(f"Fetching {warehouse_name} warehouse inventory CSV...")
    # In a real scenario, this would involve an HTTP request or SFTP transfer
    return f"warehouse_{warehouse_name}_inventory.csv"

def normalize_skus(warehouse_name: str):
    """Simulates normalizing SKU formats in a CSV file."""
    input_file = f"warehouse_{warehouse_name}_inventory.csv"
    output_file = f"normalized_{warehouse_name}_inventory.csv"
    print(f"Normalizing SKUs for {warehouse_name} using {input_file} -> {output_file}")
    return output_file

def reconcile_inventories():
    """Simulates comparing all normalized inventories to find discrepancies."""
    inputs = [
        "normalized_north_inventory.csv",
        "normalized_south_inventory.csv",
        "normalized_east_inventory.csv",
        "normalized_west_inventory.csv"
    ]
    print(f"Reconciling inventories using: {inputs}")
    output_file = "inventory_discrepancies_report.csv"
    print(f"Discrepancies detected. Report generated: {output_file}")
    return output_file

def generate_report(discrepancy_report: str):
    """Simulates generating a final PDF report."""
    print(f"Generating final PDF report based on {discrepancy_report}")
    final_output = "retail_inventory_reconciliation_final.pdf"
    print(f"Final report ready: {final_output}")

with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from four warehouses, normalize SKUs, and reconcile discrepancies.',
    schedule_interval=None,
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation'],
) as dag:

    # --- North Warehouse Branch ---
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'north'}
    )

    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'north'}
    )

    # --- South Warehouse Branch ---
    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'south'}
    )

    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'south'}
    )

    # --- East Warehouse Branch ---
    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'east'}
    )

    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'east'}
    )

    # --- West Warehouse Branch ---
    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'west'}
    )

    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'west'}
    )

    # --- Fan-In / Reconciliation ---
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_inventories
    )

    # --- Final Report ---
    generate_final_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_report,
        op_kwargs={'discrepancy_report': 'inventory_discrepancies_report.csv'}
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