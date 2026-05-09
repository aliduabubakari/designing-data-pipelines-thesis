import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# --- Task Implementations ---

def fetch_warehouse_csv(warehouse_name):
    """
    Simulates fetching a CSV from the Warehouse Management System.
    """
    filename = f"warehouse_{warehouse_name}_inventory.csv"
    logging.info(f"Fetching inventory data for {warehouse_name} warehouse...")
    # In a real scenario, this would use an HTTP request or API call to the WMS
    with open(filename, "w") as f:
        f.write("sku,quantity\nSKU-123,10\nSKU-456,20")
    logging.info(f"Successfully saved to {filename}")
    return filename

def normalize_skus(warehouse_name):
    """
    Simulates normalizing SKU formats for a specific warehouse.
    """
    input_file = f"warehouse_{warehouse_name}_inventory.csv"
    output_file = f"normalized_{warehouse_name}_inventory.csv"
    logging.info(f"Normalizing SKUs for {warehouse_name} warehouse from {input_file}...")
    # Simulation of normalization logic
    with open(input_file, "r") as f_in, open(output_file, "w") as f_out:
        data = f_in.read()
        normalized_data = data.replace("SKU-", "NORM-")
        f_out.write(normalized_data)
    logging.info(f"Successfully saved normalized data to {output_file}")
    return output_file

def reconcile_inventories():
    """
    Compares normalized inventories from all warehouses and detects discrepancies.
    """
    warehouses = ['north', 'south', 'east', 'west']
    input_files = [f"normalized_{w}_inventory.csv" for w in warehouses]
    output_file = "inventory_discrepancies_report.csv"
    
    logging.info(f"Reconciling inventories from: {input_files}")
    # Simulation of reconciliation logic
    with open(output_file, "w") as f:
        f.write("sku,discrepancy_found,details\nNORM-123,False,All match\nNORM-456,True,East mismatch")
    
    logging.info(f"Discrepancy report generated: {output_file}")
    return output_file

def generate_final_report():
    """
    Generates the final PDF report based on the discrepancy CSV.
    """
    input_file = "inventory_discrepancies_report.csv"
    output_file = "retail_inventory_reconciliation_final.pdf"
    
    logging.info(f"Generating final PDF report from {input_file}...")
    # Simulation of PDF generation
    with open(output_file, "w") as f:
        f.write("Retail Inventory Reconciliation Final Report\nStatus: Completed\nRecommendations: Audit East Warehouse.")
    
    logging.info(f"Final report saved to {output_file}")
    return output_file

# --- DAG Definition ---

with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from four warehouses, normalize, reconcile, and report',
    schedule_interval=None,
    catchup=False,
    tags=['retail', 'inventory'],
) as dag:

    # Warehouse list for fan-out
    warehouses = ['north', 'south', 'east', 'west']
    
    # We will store the normalization tasks to pass them as dependencies to the reconciliation task
    normalization_tasks = []

    for wh in warehouses:
        # 1. Fetch Task
        fetch_task = PythonOperator(
            task_id=f'fetch_{wh}_warehouse_csv',
            python_callable=fetch_warehouse_csv,
            op_kwargs={'warehouse_name': wh},
        )

        # 2. Normalize Task
        norm_task = PythonOperator(
            task_id=f'normalize_{wh}_skus',
            python_callable=normalize_skus,
            op_kwargs={'warehouse_name': wh},
        )

        # Dependency: Fetch -> Normalize
        fetch_task >> norm_task
        normalization_tasks.append(norm_task)

    # 3. Reconcile Task (Fan-in)
    reconcile_all = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_inventories,
    )

    # 4. Final Report Task
    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )

    # Set dependencies for fan-in and final step
    normalization_tasks >> reconcile_all >> generate_report