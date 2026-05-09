import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
import pandas as pd
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_north_warehouse_csv():
    """Simulate fetching north warehouse inventory CSV."""
    logging.info("Fetching north warehouse inventory CSV")
    df = pd.DataFrame({
        'sku': ['NORTH-001', 'NORTH-002', 'NORTH-003'],
        'quantity': [100, 150, 200],
        'location': ['A1', 'A2', 'A3']
    })
    df.to_csv('/tmp/warehouse_north_inventory.csv', index=False)
    logging.info(f"Created /tmp/warehouse_north_inventory.csv with {len(df)} rows")

def fetch_south_warehouse_csv():
    """Simulate fetching south warehouse inventory CSV."""
    logging.info("Fetching south warehouse inventory CSV")
    df = pd.DataFrame({
        'sku': ['SOUTH-001', 'SOUTH-002', 'SOUTH-003'],
        'quantity': [120, 130, 180],
        'location': ['B1', 'B2', 'B3']
    })
    df.to_csv('/tmp/warehouse_south_inventory.csv', index=False)
    logging.info(f"Created /tmp/warehouse_south_inventory.csv with {len(df)} rows")

def fetch_east_warehouse_csv():
    """Simulate fetching east warehouse inventory CSV."""
    logging.info("Fetching east warehouse inventory CSV")
    df = pd.DataFrame({
        'sku': ['EAST-001', 'EAST-002', 'EAST-003'],
        'quantity': [90, 160, 210],
        'location': ['C1', 'C2', 'C3']
    })
    df.to_csv('/tmp/warehouse_east_inventory.csv', index=False)
    logging.info(f"Created /tmp/warehouse_east_inventory.csv with {len(df)} rows")

def fetch_west_warehouse_csv():
    """Simulate fetching west warehouse inventory CSV."""
    logging.info("Fetching west warehouse inventory CSV")
    df = pd.DataFrame({
        'sku': ['WEST-001', 'WEST-002', 'WEST-003'],
        'quantity': [110, 140, 190],
        'location': ['D1', 'D2', 'D3']
    })
    df.to_csv('/tmp/warehouse_west_inventory.csv', index=False)
    logging.info(f"Created /tmp/warehouse_west_inventory.csv with {len(df)} rows")

def normalize_north_skus():
    """Normalize north warehouse SKU formats."""
    logging.info("Normalizing north warehouse SKUs")
    df = pd.read_csv('/tmp/warehouse_north_inventory.csv')
    df['sku'] = df['sku'].str.replace('NORTH-', 'WH-')
    df.to_csv('/tmp/normalized_north_inventory.csv', index=False)
    logging.info(f"Created /tmp/normalized_north_inventory.csv with {len(df)} rows")

def normalize_south_skus():
    """Normalize south warehouse SKU formats."""
    logging.info("Normalizing south warehouse SKUs")
    df = pd.read_csv('/tmp/warehouse_south_inventory.csv')
    df['sku'] = df['sku'].str.replace('SOUTH-', 'WH-')
    df.to_csv('/tmp/normalized_south_inventory.csv', index=False)
    logging.info(f"Created /tmp/normalized_south_inventory.csv with {len(df)} rows")

def normalize_east_skus():
    """Normalize east warehouse SKU formats."""
    logging.info("Normalizing east warehouse SKUs")
    df = pd.read_csv('/tmp/warehouse_east_inventory.csv')
    df['sku'] = df['sku'].str.replace('EAST-', 'WH-')
    df.to_csv('/tmp/normalized_east_inventory.csv', index=False)
    logging.info(f"Created /tmp/normalized_east_inventory.csv with {len(df)} rows")

def normalize_west_skus():
    """Normalize west warehouse SKU formats."""
    logging.info("Normalizing west warehouse SKUs")
    df = pd.read_csv('/tmp/warehouse_west_inventory.csv')
    df['sku'] = df['sku'].str.replace('WEST-', 'WH-')
    df.to_csv('/tmp/normalized_west_inventory.csv', index=False)
    logging.info(f"Created /tmp/normalized_west_inventory.csv with {len(df)} rows")

def reconcile_all_inventories():
    """Compare normalized warehouse inventories and detect discrepancies."""
    logging.info("Reconciling all inventories")
    
    files = [
        '/tmp/normalized_north_inventory.csv',
        '/tmp/normalized_south_inventory.csv',
        '/tmp/normalized_east_inventory.csv',
        '/tmp/normalized_west_inventory.csv'
    ]
    
    dfs = []
    for file in files:
        if os.path.exists(file):
            df = pd.read_csv(file)
            df['source'] = os.path.basename(file).replace('normalized_', '').replace('_inventory.csv', '')
            dfs.append(df)
    
    if dfs:
        combined = pd.concat(dfs, ignore_index=True)
        
        discrepancies = combined.groupby('sku').agg({
            'quantity': ['min', 'max', 'count'],
            'source': lambda x: ','.join(x)
        }).reset_index()
        
        discrepancies.columns = ['sku', 'min_quantity', 'max_quantity', 'warehouse_count', 'sources']
        discrepancies['discrepancy'] = discrepancies['max_quantity'] - discrepancies['min_quantity']
        
        discrepancies.to_csv('/tmp/inventory_discrepancies_report.csv', index=False)
        logging.info(f"Created /tmp/inventory_discrepancies_report.csv with {len(discrepancies)} discrepancies")
    else:
        logging.warning("No normalized inventory files found")

def generate_final_report():
    """Generate the final reconciliation report."""
    logging.info("Generating final report")
    
    if os.path.exists('/tmp/inventory_discrepancies_report.csv'):
        df = pd.read_csv('/tmp/inventory_discrepancies_report.csv')
        
        report_content = f"""
        Retail Inventory Reconciliation Report
        Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        
        Summary:
        - Total SKUs analyzed: {len(df)}
        - SKUs with discrepancies: {len(df[df['discrepancy'] > 0])}
        - Maximum discrepancy: {df['discrepancy'].max() if len(df) > 0 else 0}
        - Average discrepancy: {df['discrepancy'].mean() if len(df) > 0 else 0}
        
        Detailed discrepancies saved to: /tmp/inventory_discrepancies_report.csv
        """
        
        with open('/tmp/retail_inventory_reconciliation_final.pdf', 'w') as f:
            f.write(report_content)
        
        logging.info("Created /tmp/retail_inventory_reconciliation_final.pdf")
    else:
        logging.warning("No discrepancies report found")

with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from four warehouses, normalize SKU formats, reconcile discrepancies, and generate reports',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation'],
) as dag:
    
    start = DummyOperator(task_id='start')
    end = DummyOperator(task_id='end')
    
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_north_warehouse_csv
    )
    
    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_south_warehouse_csv
    )
    
    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_east_warehouse_csv
    )
    
    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_west_warehouse_csv
    )
    
    north_sensor = FileSensor(
        task_id='wait_for_north_csv',
        filepath='/tmp/warehouse_north_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    south_sensor = FileSensor(
        task_id='wait_for_south_csv',
        filepath='/tmp/warehouse_south_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    east_sensor = FileSensor(
        task_id='wait_for_east_csv',
        filepath='/tmp/warehouse_east_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    west_sensor = FileSensor(
        task_id='wait_for_west_csv',
        filepath='/tmp/warehouse_west_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_north_skus
    )
    
    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_south_skus
    )
    
    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_east_skus
    )
    
    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_west_skus
    )
    
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories
    )
    
    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report
    )
    
    start >> [fetch_north, fetch_south, fetch_east, fetch_west]
    
    fetch_north >> north_sensor >> normalize_north
    fetch_south >> south_sensor >> normalize_south
    fetch_east >> east_sensor >> normalize_east
    fetch_west >> west_sensor >> normalize_west
    
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile >> generate_report >> end