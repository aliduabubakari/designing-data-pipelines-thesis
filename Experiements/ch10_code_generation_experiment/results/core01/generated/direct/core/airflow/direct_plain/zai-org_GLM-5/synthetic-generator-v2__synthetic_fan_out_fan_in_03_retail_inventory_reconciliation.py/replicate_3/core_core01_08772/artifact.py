"""
Retail Inventory Reconciliation DAG

Fetches inventory extracts from four warehouses, normalizes SKU formats,
reconciles discrepancies across all inventories, and generates reports.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import os
import csv

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Data directory for inventory files
DATA_DIR = '/tmp/retail_inventory'

# Warehouse file mappings
WAREHOUSE_FILES = {
    'north': {
        'raw': 'warehouse_north_inventory.csv',
        'normalized': 'normalized_north_inventory.csv'
    },
    'south': {
        'raw': 'warehouse_south_inventory.csv',
        'normalized': 'normalized_south_inventory.csv'
    },
    'east': {
        'raw': 'warehouse_east_inventory.csv',
        'normalized': 'normalized_east_inventory.csv'
    },
    'west': {
        'raw': 'warehouse_west_inventory.csv',
        'normalized': 'normalized_west_inventory.csv'
    }
}


def fetch_warehouse_csv(warehouse_name: str, **context) -> str:
    """
    Fetch warehouse inventory CSV from warehouse management system.
    
    Args:
        warehouse_name: Name of the warehouse (north, south, east, west)
        
    Returns:
        Path to the fetched inventory file
    """
    os.makedirs(DATA_DIR, exist_ok=True)
    output_file = os.path.join(DATA_DIR, WAREHOUSE_FILES[warehouse_name]['raw'])
    
    # Simulate fetching data from warehouse management system
    # In production, this would connect to actual WMS API or file source
    sample_data = [
        ['sku', 'quantity', 'location', 'last_updated'],
        [f'{warehouse_name.upper()}-SKU-001', '100', f'{warehouse_name}-A1', '2024-01-15'],
        [f'{warehouse_name.upper()}-SKU-002', '250', f'{warehouse_name}-B2', '2024-01-15'],
        [f'{warehouse_name.upper()}-SKU-003', '75', f'{warehouse_name}-C3', '2024-01-15'],
        [f'{warehouse_name.upper()}-SKU-004', '180', f'{warehouse_name}-D4', '2024-01-15'],
    ]
    
    with open(output_file, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(sample_data)
    
    print(f"Fetched {warehouse_name} warehouse inventory to {output_file}")
    return output_file


def normalize_skus(warehouse_name: str, **context) -> str:
    """
    Normalize SKU formats for a warehouse inventory.
    
    Standardizes SKU format by removing warehouse-specific prefixes
    and applying consistent formatting across all warehouses.
    
    Args:
        warehouse_name: Name of the warehouse (north, south, east, west)
        
    Returns:
        Path to the normalized inventory file
    """
    input_file = os.path.join(DATA_DIR, WAREHOUSE_FILES[warehouse_name]['raw'])
    output_file = os.path.join(DATA_DIR, WAREHOUSE_FILES[warehouse_name]['normalized'])
    
    # Read raw inventory
    with open(input_file, 'r', newline='') as f:
        reader = csv.reader(f)
        rows = list(reader)
    
    # Normalize SKU format: convert to standard format
    normalized_rows = [rows[0]]  # Keep header
    for row in rows[1:]:
        normalized_row = row.copy()
        sku = row[0]
        # Remove warehouse prefix and standardize SKU format
        sku_parts = sku.split('-')
        if len(sku_parts) >= 2:
            normalized_sku = f"SKU-{sku_parts[-1].zfill(3)}"
        else:
            normalized_sku = f"SKU-{sku.zfill(3)}"
        normalized_row[0] = normalized_sku
        normalized_rows.append(normalized_row)
    
    # Write normalized inventory
    with open(output_file, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(normalized_rows)
    
    print(f"Normalized {warehouse_name} warehouse SKUs to {output_file}")
    return output_file


def reconcile_all_inventories(**context) -> str:
    """
    Compare normalized warehouse inventories and detect discrepancies.
    
    Reads all normalized inventory files and identifies SKUs with
    quantity mismatches across warehouses.
    
    Returns:
        Path to the discrepancies report file
    """
    discrepancies = []
    
    # Read all normalized inventories
    inventories = {}
    for warehouse_name in ['north', 'south', 'east', 'west']:
        file_path = os.path.join(DATA_DIR, WAREHOUSE_FILES[warehouse_name]['normalized'])
        with open(file_path, 'r', newline='') as f:
            reader = csv.DictReader(f)
            inventories[warehouse_name] = {row['sku']: row for row in reader}
    
    # Find all unique SKUs across all warehouses
    all_skus = set()
    for inv in inventories.values():
        all_skus.update(inv.keys())
    
    # Compare quantities across warehouses
    for sku in sorted(all_skus):
        quantities = {}
        for warehouse_name, inv in inventories.items():
            if sku in inv:
                quantities[warehouse_name] = int(inv[sku]['quantity'])
            else:
                quantities[warehouse_name] = 0
        
        # Check for discrepancies (different quantities across warehouses)
        unique_quantities = set(quantities.values())
        if len(unique_quantities) > 1:
            discrepancies.append({
                'sku': sku,
                'north_qty': quantities.get('north', 0),
                'south_qty': quantities.get('south', 0),
                'east_qty': quantities.get('east', 0),
                'west_qty': quantities.get('west', 0),
                'discrepancy_type': 'quantity_mismatch'
            })
    
    # Write discrepancies report
    output_file = os.path.join(DATA_DIR, 'inventory_discrepancies_report.csv')
    with open(output_file, 'w', newline='') as f:
        fieldnames = ['sku', 'north_qty', 'south_qty', 'east_qty', 'west_qty', 'discrepancy_type']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(discrepancies)
    
    print(f"Found {len(discrepancies)} discrepancies, saved to {output_file}")
    return output_file


def generate_final_report(**context) -> str:
    """
    Generate the final reconciliation report and recommendations.
    
    Creates a comprehensive report summarizing inventory discrepancies
    and provides recommendations for resolution.
    
    Returns:
        Path to the final report file
    """
    discrepancies_file = os.path.join(DATA_DIR, 'inventory_discrepancies_report.csv')
    output_file = os.path.join(DATA_DIR, 'retail_inventory_reconciliation_final.pdf')
    
    # Read discrepancies
    with open(discrepancies_file, 'r', newline='') as f:
        reader = csv.DictReader(f)
        discrepancies = list(reader)
    
    # Generate report content
    report_lines = [
        "Retail Inventory Reconciliation Report",
        "=" * 40,
        f"Report Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        "",
        f"Total Discrepancies Found: {len(discrepancies)}",
        "",
        "Discrepancy Details:",
        "-" * 40,
    ]
    
    for d in discrepancies:
        report_lines.extend([
            f"SKU: {d['sku']}",
            f"  North Warehouse: {d['north_qty']} units",
            f"  South Warehouse: {d['south_qty']} units",
            f"  East Warehouse: {d['east_qty']} units",
            f"  West Warehouse: {d['west_qty']} units",
            f"  Issue: {d['discrepancy_type'].replace('_', ' ').title()}",
            "",
        ])
    
    report_lines.extend([
        "Recommendations:",
        "-" * 40,
        "1. Conduct physical inventory count for affected SKUs",
        "2. Verify warehouse management system data integrity",
        "3. Review inventory transfer logs for discrepancies",
        "4. Implement automated reconciliation alerts",
        "",
        "End of Report",
    ])
    
    report_content = "\n".join(report_lines)
    
    # Write report file (text-based PDF placeholder)
    with open(output_file, 'w') as f:
        f.write(report_content)
    
    print(f"Generated final report at {output_file}")
    return output_file


# Define the DAG
with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from four warehouses, normalize SKU formats, '
                'reconcile discrepancies, and generate reports',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=['retail', 'inventory', 'fan_out_fan_in', 'reconciliation'],
) as dag:
    
    # Fan-out: Parallel fetch tasks for each warehouse
    fetch_north_warehouse_csv = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'north'},
    )
    
    fetch_south_warehouse_csv = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'south'},
    )
    
    fetch_east_warehouse_csv = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'east'},
    )
    
    fetch_west_warehouse_csv = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'west'},
    )
    
    # Normalize tasks - one per warehouse
    normalize_north_skus = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'north'},
    )
    
    normalize_south_skus = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'south'},
    )
    
    normalize_east_skus = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'east'},
    )
    
    normalize_west_skus = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'west'},
    )
    
    # Fan-in: Reconcile all inventories
    reconcile_all_inventories = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )
    
    # Generate final report
    generate_final_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )
    
    # Define dependencies: Fan-out/Fan-in pattern
    # Each fetch task feeds into its corresponding normalize task
    fetch_north_warehouse_csv >> normalize_north_skus
    fetch_south_warehouse_csv >> normalize_south_skus
    fetch_east_warehouse_csv >> normalize_east_skus
    fetch_west_warehouse_csv >> normalize_west_skus
    
    # All normalize tasks converge at reconcile (fan-in)
    [normalize_north_skus, normalize_south_skus, normalize_east_skus, normalize_west_skus] >> reconcile_all_inventories
    
    # Reconcile feeds into final report generation
    reconcile_all_inventories >> generate_final_report