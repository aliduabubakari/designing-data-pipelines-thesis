import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

def fetch_north_warehouse_csv():
    """Simulate fetching north warehouse inventory CSV."""
    import pandas as pd
    import numpy as np
    
    # Create sample data
    data = {
        'sku': [f'NORTH-{i:03d}' for i in range(1, 11)],
        'product_name': [f'Product North {i}' for i in range(1, 11)],
        'quantity': np.random.randint(10, 100, 10),
        'location': ['A1', 'A2', 'A3', 'A4', 'A5', 'B1', 'B2', 'B3', 'B4', 'B5']
    }
    
    df = pd.DataFrame(data)
    df.to_csv('/tmp/warehouse_north_inventory.csv', index=False)
    print("Fetched north warehouse inventory CSV")

def fetch_south_warehouse_csv():
    """Simulate fetching south warehouse inventory CSV."""
    import pandas as pd
    import numpy as np
    
    data = {
        'sku': [f'SOUTH_{i:03d}' for i in range(1, 11)],
        'product_name': [f'Product South {i}' for i in range(1, 11)],
        'quantity': np.random.randint(10, 100, 10),
        'location': ['C1', 'C2', 'C3', 'C4', 'C5', 'D1', 'D2', 'D3', 'D4', 'D5']
    }
    
    df = pd.DataFrame(data)
    df.to_csv('/tmp/warehouse_south_inventory.csv', index=False)
    print("Fetched south warehouse inventory CSV")

def fetch_east_warehouse_csv():
    """Simulate fetching east warehouse inventory CSV."""
    import pandas as pd
    import numpy as np
    
    data = {
        'sku': [f'East-{i:03d}' for i in range(1, 11)],
        'product_name': [f'Product East {i}' for i in range(1, 11)],
        'quantity': np.random.randint(10, 100, 10),
        'location': ['E1', 'E2', 'E3', 'E4', 'E5', 'F1', 'F2', 'F3', 'F4', 'F5']
    }
    
    df = pd.DataFrame(data)
    df.to_csv('/tmp/warehouse_east_inventory.csv', index=False)
    print("Fetched east warehouse inventory CSV")

def fetch_west_warehouse_csv():
    """Simulate fetching west warehouse inventory CSV."""
    import pandas as pd
    import numpy as np
    
    data = {
        'sku': [f'WEST_{i:03d}' for i in range(1, 11)],
        'product_name': [f'Product West {i}' for i in range(1, 11)],
        'quantity': np.random.randint(10, 100, 10),
        'location': ['G1', 'G2', 'G3', 'G4', 'G5', 'H1', 'H2', 'H3', 'H4', 'H5']
    }
    
    df = pd.DataFrame(data)
    df.to_csv('/tmp/warehouse_west_inventory.csv', index=False)
    print("Fetched west warehouse inventory CSV")

def normalize_north_skus():
    """Normalize north warehouse SKU formats."""
    import pandas as pd
    
    df = pd.read_csv('/tmp/warehouse_north_inventory.csv')
    # Normalize SKU format: remove hyphens, make uppercase
    df['sku'] = df['sku'].str.replace('-', '').str.upper()
    df.to_csv('/tmp/normalized_north_inventory.csv', index=False)
    print("Normalized north warehouse SKUs")

def normalize_south_skus():
    """Normalize south warehouse SKU formats."""
    import pandas as pd
    
    df = pd.read_csv('/tmp/warehouse_south_inventory.csv')
    # Normalize SKU format: replace underscores with dashes
    df['sku'] = df['sku'].str.replace('_', '-')
    df.to_csv('/tmp/normalized_south_inventory.csv', index=False)
    print("Normalized south warehouse SKUs")

def normalize_east_skus():
    """Normalize east warehouse SKU formats."""
    import pandas as pd
    
    df = pd.read_csv('/tmp/warehouse_east_inventory.csv')
    # Normalize SKU format: make all uppercase
    df['sku'] = df['sku'].str.upper()
    df.to_csv('/tmp/normalized_east_inventory.csv', index=False)
    print("Normalized east warehouse SKUs")

def normalize_west_skus():
    """Normalize west warehouse SKU formats."""
    import pandas as pd
    
    df = pd.read_csv('/tmp/warehouse_west_inventory.csv')
    # Normalize SKU format: replace underscores with dashes
    df['sku'] = df['sku'].str.replace('_', '-')
    df.to_csv('/tmp/normalized_west_inventory.csv', index=False)
    print("Normalized west warehouse SKUs")

def reconcile_all_inventories():
    """Compare normalized warehouse inventories and detect discrepancies."""
    import pandas as pd
    from functools import reduce
    
    # Read all normalized inventories
    north_df = pd.read_csv('/tmp/normalized_north_inventory.csv')
    south_df = pd.read_csv('/tmp/normalized_south_inventory.csv')
    east_df = pd.read_csv('/tmp/normalized_east_inventory.csv')
    west_df = pd.read_csv('/tmp/normalized_west_inventory.csv')
    
    # Add warehouse identifier
    north_df['warehouse'] = 'NORTH'
    south_df['warehouse'] = 'SOUTH'
    east_df['warehouse'] = 'EAST'
    west_df['warehouse'] = 'WEST'
    
    # Combine all data
    all_inventory = pd.concat([north_df, south_df, east_df, west_df])
    
    # Find discrepancies - same SKU with different quantities across warehouses
    discrepancies = []
    
    # Group by SKU and check if quantities differ
    for sku, group in all_inventory.groupby('sku'):
        if len(group) > 1:
            quantities = group['quantity'].unique()
            if len(quantities) > 1:
                discrepancy = {
                    'sku': sku,
                    'product_name': group['product_name'].iloc[0],
                    'warehouses': ', '.join(group['warehouse'].tolist()),
                    'quantities': ', '.join(map(str, group['quantity'].tolist())),
                    'variance': max(quantities) - min(quantities)
                }
                discrepancies.append(discrepancy)
    
    # Create discrepancies report
    if discrepancies:
        discrepancies_df = pd.DataFrame(discrepancies)
        discrepancies_df.to_csv('/tmp/inventory_discrepancies_report.csv', index=False)
        print(f"Found {len(discrepancies)} discrepancies")
    else:
        # Create empty report if no discrepancies
        pd.DataFrame(columns=['sku', 'product_name', 'warehouses', 'quantities', 'variance']).to_csv(
            '/tmp/inventory_discrepancies_report.csv', index=False
        )
        print("No discrepancies found")

def generate_final_report():
    """Generate the final reconciliation report."""
    import pandas as pd
    from fpdf import FPDF
    
    # Read discrepancies report
    discrepancies_df = pd.read_csv('/tmp/inventory_discrepancies_report.csv')
    
    # Create PDF report
    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Arial", size=12)
    
    # Title
    pdf.cell(200, 10, txt="Retail Inventory Reconciliation Report", ln=1, align='C')
    pdf.ln(10)
    
    # Summary
    pdf.set_font("Arial", size=10)
    pdf.cell(200, 10, txt=f"Report generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", ln=1)
    pdf.cell(200, 10, txt=f"Total discrepancies found: {len(discrepancies_df)}", ln=1)
    pdf.ln(10)
    
    # Add discrepancies table if any exist
    if len(discrepancies_df) > 0:
        pdf.set_font("Arial", size=10, style='B')
        pdf.cell(200, 10, txt="Discrepancies Summary:", ln=1)
        pdf.set_font("Arial", size=9)
        
        for index, row in discrepancies_df.iterrows():
            pdf.cell(200, 8, txt=f"SKU: {row['sku']} - Product: {row['product_name']}", ln=1)
            pdf.cell(200, 8, txt=f"  Warehouses: {row['warehouses']}", ln=1)
            pdf.cell(200, 8, txt=f"  Quantities: {row['quantities']} (Variance: {row['variance']})", ln=1)
            pdf.ln(2)
    else:
        pdf.cell(200, 10, txt="No discrepancies found across all warehouses.", ln=1)
    
    # Save PDF
    pdf.output('/tmp/retail_inventory_reconciliation_final.pdf')
    print("Generated final reconciliation report")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory from four warehouses, normalize SKUs, reconcile discrepancies, and generate reports',
    schedule_interval=None,  # Unknown schedule, set to None
    start_date=days_ago(1),
    catchup=False,  # Unknown catchup preference, set to False
    tags=['retail', 'inventory', 'reconciliation'],
) as dag:
    
    start = DummyOperator(task_id='start')
    end = DummyOperator(task_id='end')
    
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
    
    # File sensors to ensure files exist before normalization
    sensor_north = FileSensor(
        task_id='sensor_north_file',
        filepath='/tmp/warehouse_north_inventory.csv',
        poke_interval=10,
        timeout=300,
    )
    
    sensor_south = FileSensor(
        task_id='sensor_south_file',
        filepath='/tmp/warehouse_south_inventory.csv',
        poke_interval=10,
        timeout=300,
    )
    
    sensor_east = FileSensor(
        task_id='sensor_east_file',
        filepath='/tmp/warehouse_east_inventory.csv',
        poke_interval=10,
        timeout=300,
    )
    
    sensor_west = FileSensor(
        task_id='sensor_west_file',
        filepath='/tmp/warehouse_west_inventory.csv',
        poke_interval=10,
        timeout=300,
    )
    
    # Normalization tasks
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
    
    # Reconciliation task
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )
    
    # Final report generation
    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )
    
    # Set up dependencies
    start >> [fetch_north, fetch_south, fetch_east, fetch_west]
    
    fetch_north >> sensor_north >> normalize_north
    fetch_south >> sensor_south >> normalize_south
    fetch_east >> sensor_east >> normalize_east
    fetch_west >> sensor_west >> normalize_west
    
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile
    
    reconcile >> generate_report >> end