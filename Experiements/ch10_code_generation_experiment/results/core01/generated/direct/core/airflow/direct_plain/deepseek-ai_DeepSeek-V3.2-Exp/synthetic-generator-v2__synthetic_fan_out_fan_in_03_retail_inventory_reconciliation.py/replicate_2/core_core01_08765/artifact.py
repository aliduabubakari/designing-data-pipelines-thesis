import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup
import pandas as pd
import logging

# Default arguments for the DAG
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
    # Simulate creating the file
    df = pd.DataFrame({
        'sku': ['NORTH-001', 'NORTH-002', 'NORTH-003'],
        'quantity': [100, 50, 75],
        'location': ['A1', 'B2', 'C3']
    })
    df.to_csv('/tmp/warehouse_north_inventory.csv', index=False)
    logging.info(f"Created file: /tmp/warehouse_north_inventory.csv with {len(df)} records")

def fetch_south_warehouse_csv():
    """Simulate fetching south warehouse inventory CSV."""
    logging.info("Fetching south warehouse inventory CSV")
    # Simulate creating the file
    df = pd.DataFrame({
        'sku': ['SOUTH-001', 'SOUTH-002', 'SOUTH-003'],
        'quantity': [80, 60, 90],
        'location': ['D4', 'E5', 'F6']
    })
    df.to_csv('/tmp/warehouse_south_inventory.csv', index=False)
    logging.info(f"Created file: /tmp/warehouse_south_inventory.csv with {len(df)} records")

def fetch_east_warehouse_csv():
    """Simulate fetching east warehouse inventory CSV."""
    logging.info("Fetching east warehouse inventory CSV")
    # Simulate creating the file
    df = pd.DataFrame({
        'sku': ['EAST-001', 'EAST-002', 'EAST-003'],
        'quantity': [120, 40, 85],
        'location': ['G7', 'H8', 'I9']
    })
    df.to_csv('/tmp/warehouse_east_inventory.csv', index=False)
    logging.info(f"Created file: /tmp/warehouse_east_inventory.csv with {len(df)} records")

def fetch_west_warehouse_csv():
    """Simulate fetching west warehouse inventory CSV."""
    logging.info("Fetching west warehouse inventory CSV")
    # Simulate creating the file
    df = pd.DataFrame({
        'sku': ['WEST-001', 'WEST-002', 'WEST-003'],
        'quantity': [95, 55, 70],
        'location': ['J10', 'K11', 'L12']
    })
    df.to_csv('/tmp/warehouse_west_inventory.csv', index=False)
    logging.info(f"Created file: /tmp/warehouse_west_inventory.csv with {len(df)} records")

def normalize_north_skus():
    """Normalize north warehouse SKU formats."""
    logging.info("Normalizing north warehouse SKUs")
    input_file = '/tmp/warehouse_north_inventory.csv'
    output_file = '/tmp/normalized_north_inventory.csv'
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input file not found: {input_file}")
    
    df = pd.read_csv(input_file)
    # Normalize SKU format: remove warehouse prefix and convert to uppercase
    df['sku'] = df['sku'].str.replace('NORTH-', '').str.upper()
    df.to_csv(output_file, index=False)
    logging.info(f"Created normalized file: {output_file}")

def normalize_south_skus():
    """Normalize south warehouse SKU formats."""
    logging.info("Normalizing south warehouse SKUs")
    input_file = '/tmp/warehouse_south_inventory.csv'
    output_file = '/tmp/normalized_south_inventory.csv'
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input file not found: {input_file}")
    
    df = pd.read_csv(input_file)
    # Normalize SKU format: remove warehouse prefix and convert to uppercase
    df['sku'] = df['sku'].str.replace('SOUTH-', '').str.upper()
    df.to_csv(output_file, index=False)
    logging.info(f"Created normalized file: {output_file}")

def normalize_east_skus():
    """Normalize east warehouse SKU formats."""
    logging.info("Normalizing east warehouse SKUs")
    input_file = '/tmp/warehouse_east_inventory.csv'
    output_file = '/tmp/normalized_east_inventory.csv'
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input file not found: {input_file}")
    
    df = pd.read_csv(input_file)
    # Normalize SKU format: remove warehouse prefix and convert to uppercase
    df['sku'] = df['sku'].str.replace('EAST-', '').str.upper()
    df.to_csv(output_file, index=False)
    logging.info(f"Created normalized file: {output_file}")

def normalize_west_skus():
    """Normalize west warehouse SKU formats."""
    logging.info("Normalizing west warehouse SKUs")
    input_file = '/tmp/warehouse_west_inventory.csv'
    output_file = '/tmp/normalized_west_inventory.csv'
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input file not found: {input_file}")
    
    df = pd.read_csv(input_file)
    # Normalize SKU format: remove warehouse prefix and convert to uppercase
    df['sku'] = df['sku'].str.replace('WEST-', '').str.upper()
    df.to_csv(output_file, index=False)
    logging.info(f"Created normalized file: {output_file}")

def reconcile_all_inventories():
    """Compare normalized warehouse inventories and detect discrepancies."""
    logging.info("Reconciling all inventories")
    
    normalized_files = [
        '/tmp/normalized_north_inventory.csv',
        '/tmp/normalized_south_inventory.csv',
        '/tmp/normalized_east_inventory.csv',
        '/tmp/normalized_west_inventory.csv'
    ]
    
    # Check all files exist
    for file in normalized_files:
        if not os.path.exists(file):
            raise FileNotFoundError(f"Normalized file not found: {file}")
    
    # Load all dataframes
    dfs = []
    warehouse_names = ['north', 'south', 'east', 'west']
    
    for i, file in enumerate(normalized_files):
        df = pd.read_csv(file)
        df['warehouse'] = warehouse_names[i]
        dfs.append(df)
    
    # Combine all data
    combined_df = pd.concat(dfs, ignore_index=True)
    
    # Find discrepancies: SKUs with different quantities across warehouses
    discrepancies = []
    
    # Group by SKU and check if quantities differ
    for sku in combined_df['sku'].unique():
        sku_data = combined_df[combined_df['sku'] == sku]
        if len(sku_data['quantity'].unique()) > 1:
            discrepancies.append({
                'sku': sku,
                'north_qty': sku_data[sku_data['warehouse'] == 'north']['quantity'].iloc[0] if 'north' in sku_data['warehouse'].values else 0,
                'south_qty': sku_data[sku_data['warehouse'] == 'south']['quantity'].iloc[0] if 'south' in sku_data['warehouse'].values else 0,
                'east_qty': sku_data[sku_data['warehouse'] == 'east']['quantity'].iloc[0] if 'east' in sku_data['warehouse'].values else 0,
                'west_qty': sku_data[sku_data['warehouse'] == 'west']['quantity'].iloc[0] if 'west' in sku_data['warehouse'].values else 0,
                'discrepancy_type': 'quantity_mismatch'
            })
    
    # Create discrepancies report
    discrepancies_df = pd.DataFrame(discrepancies)
    output_file = '/tmp/inventory_discrepancies_report.csv'
    discrepancies_df.to_csv(output_file, index=False)
    
    logging.info(f"Created discrepancies report: {output_file} with {len(discrepancies_df)} discrepancies")

def generate_final_report():
    """Generate the final reconciliation report."""
    logging.info("Generating final report")
    
    input_file = '/tmp/inventory_discrepancies_report.csv'
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Discrepancies file not found: {input_file}")
    
    # Read discrepancies
    discrepancies_df = pd.read_csv(input_file)
    
    # Create a simple text report (in a real scenario, this would generate a PDF)
    report_content = f"""
    RETAIL INVENTORY RECONCILIATION REPORT
    Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    
    SUMMARY:
    - Total discrepancies found: {len(discrepancies_df)}
    - Warehouses analyzed: North, South, East, West
    
    DISCREPANCIES DETAILS:
    """
    
    for _, row in discrepancies_df.iterrows():
        report_content += f"""
    SKU: {row['sku']}
      North: {row['north_qty']}
      South: {row['south_qty']}
      East: {row['east_qty']}
      West: {row['west_qty']}
      Type: {row['discrepancy_type']}
    """
    
    report_content += "\n\nRECOMMENDATIONS:\n"
    report_content += "1. Investigate quantity mismatches for the above SKUs\n"
    report_content += "2. Consider inventory transfers to balance stock\n"
    report_content += "3. Review ordering processes for inconsistent items\n"
    
    # Write report to file (simulating PDF generation)
    output_file = '/tmp/retail_inventory_reconciliation_final.pdf'
    with open(output_file, 'w') as f:
        f.write(report_content)
    
    logging.info(f"Created final report: {output_file}")
    logging.info(f"Report summary: {len(discrepancies_df)} discrepancies found")

# Define the DAG
with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory from four warehouses, normalize SKUs, reconcile discrepancies, and generate reports',
    schedule_interval=None,  # Manual trigger
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation'],
) as dag:
    
    start = DummyOperator(task_id='start')
    end = DummyOperator(task_id='end')
    
    # Fetch tasks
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
    
    # File sensors to ensure files exist before normalization
    sensor_north = FileSensor(
        task_id='sensor_north_file',
        filepath='/tmp/warehouse_north_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    sensor_south = FileSensor(
        task_id='sensor_south_file',
        filepath='/tmp/warehouse_south_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    sensor_east = FileSensor(
        task_id='sensor_east_file',
        filepath='/tmp/warehouse_east_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    sensor_west = FileSensor(
        task_id='sensor_west_file',
        filepath='/tmp/warehouse_west_inventory.csv',
        poke_interval=10,
        timeout=300
    )
    
    # Normalization tasks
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
    
    # Reconciliation task
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories
    )
    
    # Final report generation
    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report
    )
    
    # Set up dependencies
    start >> [fetch_north, fetch_south, fetch_east, fetch_west]
    
    fetch_north >> sensor_north >> normalize_north
    fetch_south >> sensor_south >> normalize_south
    fetch_east >> sensor_east >> normalize_east
    fetch_west >> sensor_west >> normalize_west
    
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile >> generate_report >> end