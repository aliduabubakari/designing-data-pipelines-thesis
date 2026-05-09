import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)


def fetch_north_warehouse_csv():
    # Fetch north warehouse inventory from warehouse management system
    with open("warehouse_north_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU001,100\n")
    logger.info("Fetched north warehouse inventory.")


def fetch_south_warehouse_csv():
    # Fetch south warehouse inventory from warehouse management system
    with open("warehouse_south_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU002,200\n")
    logger.info("Fetched south warehouse inventory.")


def fetch_east_warehouse_csv():
    # Fetch east warehouse inventory from warehouse management system
    with open("warehouse_east_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU003,150\n")
    logger.info("Fetched east warehouse inventory.")


def fetch_west_warehouse_csv():
    # Fetch west warehouse inventory from warehouse management system
    with open("warehouse_west_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU004,300\n")
    logger.info("Fetched west warehouse inventory.")


def normalize_north_skus():
    # Normalize north warehouse SKU formats
    with open("normalized_north_inventory.csv", "w") as f:
        f.write("sku,quantity\nNORTH-SKU001,100\n")
    logger.info("Normalized north warehouse SKUs.")


def normalize_south_skus():
    # Normalize south warehouse SKU formats
    with open("normalized_south_inventory.csv", "w") as f:
        f.write("sku,quantity\nSOUTH-SKU002,200\n")
    logger.info("Normalized south warehouse SKUs.")


def normalize_east_skus():
    # Normalize east warehouse SKU formats
    with open("normalized_east_inventory.csv", "w") as f:
        f.write("sku,quantity\nEAST-SKU003,150\n")
    logger.info("Normalized east warehouse SKUs.")


def normalize_west_skus():
    # Normalize west warehouse SKU formats
    with open("normalized_west_inventory.csv", "w") as f:
        f.write("sku,quantity\nWEST-SKU004,300\n")
    logger.info("Normalized west warehouse SKUs.")


def reconcile_all_inventories():
    # Compare normalized inventories and detect discrepancies
    with open("inventory_discrepancies_report.csv", "w") as f:
        f.write("sku,warehouse,difference\nNORTH-SKU001,North,0\n")
    logger.info("Reconciled all warehouse inventories.")


def generate_final_report():
    # Generate final reconciliation report and recommendations
    with open("retail_inventory_reconciliation_final.pdf", "w") as f:
        f.write("PDF Report Content")
    logger.info("Generated final reconciliation report.")


default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="retail_inventory_reconciliation",
    default_args=default_args,
    description="Fetch inventory extracts from four warehouses, normalize SKU formats, reconcile discrepancies, and generate reports.",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["retail", "inventory", "reconciliation"],
) as dag:

    fetch_north = PythonOperator(
        task_id="fetch_north_warehouse_csv",
        python_callable=fetch_north_warehouse_csv,
    )

    fetch_south = PythonOperator(
        task_id="fetch_south_warehouse_csv",
        python_callable=fetch_south_warehouse_csv,
    )

    fetch_east = PythonOperator(
        task_id="fetch_east_warehouse_csv",
        python_callable=fetch_east_warehouse_csv,
    )

    fetch_west = PythonOperator(
        task_id="fetch_west_warehouse_csv",
        python_callable=fetch_west_warehouse_csv,
    )

    normalize_north = PythonOperator(
        task_id="normalize_north_skus",
        python_callable=normalize_north_skus,
    )

    normalize_south = PythonOperator(
        task_id="normalize_south_skus",
        python_callable=normalize_south_skus,
    )

    normalize_east = PythonOperator(
        task_id="normalize_east_skus",
        python_callable=normalize_east_skus,
    )

    normalize_west = PythonOperator(
        task_id="normalize_west_skus",
        python_callable=normalize_west_skus,
    )

    reconcile = PythonOperator(
        task_id="reconcile_all_inventories",
        python_callable=reconcile_all_inventories,
    )

    final_report = PythonOperator(
        task_id="generate_final_report",
        python_callable=generate_final_report,
    )

    # Fan-out dependencies
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west

    # Fan-in dependencies
    normalize_north >> reconcile
    normalize_south >> reconcile
    normalize_east >> reconcile
    normalize_west >> reconcile

    # Final step
    reconcile >> final_report