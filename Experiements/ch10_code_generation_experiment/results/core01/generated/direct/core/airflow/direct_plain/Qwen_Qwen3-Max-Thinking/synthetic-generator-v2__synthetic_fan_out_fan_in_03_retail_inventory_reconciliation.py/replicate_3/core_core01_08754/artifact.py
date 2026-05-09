from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_north_warehouse_csv():
    # Placeholder implementation: in real use, this would fetch from WMS
    with open('warehouse_north_inventory.csv', 'w') as f:
        f.write("sku,quantity\nN123,100\nN456,200\n")

def fetch_south_warehouse_csv():
    with open('warehouse_south_inventory.csv', 'w') as f:
        f.write("sku,quantity\nS123,150\nS456,250\n")

def fetch_east_warehouse_csv():
    with open('warehouse_east_inventory.csv', 'w') as f:
        f.write("sku,quantity\nE123,130\nE456,220\n")

def fetch_west_warehouse_csv():
    with open('warehouse_west_inventory.csv', 'w') as f:
        f.write("sku,quantity\nW123,170\nW456,210\n")

def normalize_north_skus():
    with open('warehouse_north_inventory.csv', 'r') as fin, \
         open('normalized_north_inventory.csv', 'w') as fout:
        fout.write(fin.read().upper())

def normalize_south_skus():
    with open('warehouse_south_inventory.csv', 'r') as fin, \
         open('normalized_south_inventory.csv', 'w') as fout:
        fout.write(fin.read().upper())

def normalize_east_skus():
    with open('warehouse_east_inventory.csv', 'r') as fin, \
         open('normalized_east_inventory.csv', 'w') as fout:
        fout.write(fin.read().upper())

def normalize_west_skus():
    with open('warehouse_west_inventory.csv', 'r') as fin, \
         open('normalized_west_inventory.csv', 'w') as fout:
        fout.write(fin.read().upper())

def reconcile_all_inventories():
    # Simple reconciliation: just concatenate for demo
    files = [
        'normalized_north_inventory.csv',
        'normalized_south_inventory.csv',
        'normalized_east_inventory.csv',
        'normalized_west_inventory.csv'
    ]
    with open('inventory_discrepancies_report.csv', 'w') as fout:
        for fname in files:
            with open(fname, 'r') as fin:
                fout.write(fin.read())

def generate_final_report():
    with open('inventory_discrepancies_report.csv', 'r') as fin, \
         open('retail_inventory_reconciliation_final.pdf', 'w') as fout:
        fout.write("PDF REPORT CONTENT\n")
        fout.write(fin.read())

with DAG(
    'retail_inventory_reconciliation',
    default_args=default_args,
    description='Retail Inventory Reconciliation Pipeline',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['retail', 'inventory'],
) as dag:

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

    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_north_skus,
    )

    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_south_skus,
    )

    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_east_skus,
    )

    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_west_skus,
    )

    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )

    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )

    # Set dependencies
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west

    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile

    reconcile >> generate_report