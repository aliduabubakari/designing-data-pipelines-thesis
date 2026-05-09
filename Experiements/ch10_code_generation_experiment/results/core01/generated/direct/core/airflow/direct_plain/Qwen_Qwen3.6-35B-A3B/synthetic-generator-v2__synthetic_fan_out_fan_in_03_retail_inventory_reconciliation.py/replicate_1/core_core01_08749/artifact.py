import logging
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

def fetch_north_warehouse_csv(**kwargs):
    logger.info("Fetching north warehouse inventory CSV...")
    with open("warehouse_north_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU001,100\n")
    logger.info("Saved warehouse_north_inventory.csv")

def fetch_south_warehouse_csv(**kwargs):
    logger.info("Fetching south warehouse inventory CSV...")
    with open("warehouse_south_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU002,200\n")
    logger.info("Saved warehouse_south_inventory.csv")

def fetch_east_warehouse_csv(**kwargs):
    logger.info("Fetching east warehouse inventory CSV...")
    with open("warehouse_east_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU003,150\n")
    logger.info("Saved warehouse_east_inventory.csv")

def fetch_west_warehouse_csv(**kwargs):
    logger.info("Fetching west warehouse inventory CSV...")
    with open("warehouse_west_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU004,300\n")
    logger.info("Saved warehouse_west_inventory.csv")

def normalize_north_skus(**kwargs):
    logger.info("Normalizing north warehouse SKUs...")
    with open("normalized_north_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU_NORTH_001,100\n")
    logger.info("Saved normalized_north_inventory.csv")

def normalize_south_skus(**kwargs):
    logger.info("Normalizing south warehouse SKUs...")
    with open("normalized_south_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU_SOUTH_002,200\n")
    logger.info("Saved normalized_south_inventory.csv")

def normalize_east_skus(**kwargs):
    logger.info("Normalizing east warehouse SKUs...")
    with open("normalized_east_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU_EAST_003,150\n")
    logger.info("Saved normalized_east_inventory.csv")

def normalize_west_skus(**kwargs):
    logger.info("Normalizing west warehouse SKUs...")
    with open("normalized_west_inventory.csv", "w") as f:
        f.write("sku,quantity\nSKU_WEST_004,300\n")
    logger.info("Saved normalized_west_inventory.csv")

def reconcile_all_inventories(**kwargs):
    logger.info("Reconciling all normalized inventories...")
    with open("inventory_discrepancies_report.csv", "w") as f:
        f.write("sku,disc_type,qty_diff\nSKU_NORTH_001,missing,0\n")
    logger.info("Saved inventory_discrepancies_report.csv")

def generate_final_report(**kwargs):
    logger.info("Generating final reconciliation report...")
    with open("retail_inventory_reconciliation_final.pdf", "w") as f:
        f.write("Final Report Content")
    logger.info("Saved retail_inventory_reconciliation_final.pdf")

default_args = {
    "owner": "airflow",
    "start_date": datetime(2023, 1, 1),
    "retries": 1,
    "retry_delay": 5,
}

with DAG(
    dag_id="retail_inventory_reconciliation",
    default_args=default_args,
    description="Retail Inventory Reconciliation Pipeline",
    schedule_interval=None,
    catchup=False,
    tags=["retail", "inventory", "reconciliation"],
) as dag:
    t_fetch_north = PythonOperator(
        task_id="fetch_north_warehouse_csv",
        python_callable=fetch_north_warehouse_csv,
    )
    t_fetch_south = PythonOperator(
        task_id="fetch_south_warehouse_csv",
        python_callable=fetch_south_warehouse_csv,
    )
    t_fetch_east = PythonOperator(
        task_id="fetch_east_warehouse_csv",
        python_callable=fetch_east_warehouse_csv,
    )
    t_fetch_west = PythonOperator(
        task_id="fetch_west_warehouse_csv",
        python_callable=fetch_west_warehouse_csv,
    )

    t_norm_north = PythonOperator(
        task_id="normalize_north_skus",
        python_callable=normalize_north_skus,
    )
    t_norm_south = PythonOperator(
        task_id="normalize_south_skus",
        python_callable=normalize_south_skus,
    )
    t_norm_east = PythonOperator(
        task_id="normalize_east_skus",
        python_callable=normalize_east_skus,
    )
    t_norm_west = PythonOperator(
        task_id="normalize_west_skus",
        python_callable=normalize_west_skus,
    )

    t_reconcile = PythonOperator(
        task_id="reconcile_all_inventories",
        python_callable=reconcile_all_inventories,
    )

    t_report = PythonOperator(
        task_id="generate_final_report",
        python_callable=generate_final_report,
    )

    t_fetch_north >> t_norm_north
    t_fetch_south >> t_norm_south
    t_fetch_east >> t_norm_east
    t_fetch_west >> t_norm_west

    t_norm_north >> t_reconcile
    t_norm_south >> t_reconcile
    t_norm_east >> t_reconcile
    t_norm_west >> t_reconcile

    t_reconcile >> t_report