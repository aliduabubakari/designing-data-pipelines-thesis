"""
Retail Inventory Reconciliation DAG

This DAG implements a fan-out/fan-in pattern for fetching inventory extracts
from four warehouses, normalizing SKU formats, reconciling discrepancies,
and generating reports.
"""

from datetime import datetime, timedelta
import csv
import os

from airflow import DAG
from airflow.operators.python import PythonOperator


# Default arguments for the DAG
default_args = {
    'owner': 'retail_ops',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# File paths for data artifacts
DATA_DIR = '/tmp/retail_inventory'
WAREHOUSE_FILES = {
    'north': {
        'raw': os.path.join(DATA_DIR, 'warehouse_north_inventory.csv'),
        'normalized': os.path.join(DATA_DIR, 'normalized_north_inventory.csv'),
    },
    'south': {
        'raw': os.path.join(DATA_DIR, 'warehouse_south_inventory.csv'),
        'normalized': os.path.join(DATA_DIR, 'normalized_south_inventory.csv'),
    },
    'east': {
        'raw': os.path.join(DATA_DIR, 'warehouse_east_inventory.csv'),
        'normalized': os.path.join(DATA_DIR, 'normalized_east_inventory.csv'),
    },
    'west': {
        'raw': os.path.join(DATA_DIR, 'warehouse_west_inventory.csv'),
        'normalized': os.path.join(DATA_DIR, 'normalized_west_inventory.csv'),
    },
}
DISCREPANCY_REPORT = os.path.join(DATA_DIR, 'inventory_discrepancies_report.csv')
FINAL_REPORT = os.path.join(DATA_DIR, 'retail_inventory_reconciliation_final.pdf')


def ensure_data_directory():
    """Ensure the data directory exists."""
    os.makedirs(DATA_DIR, exist_ok=True)


def fetch_warehouse_csv(warehouse: str, output_file: str, **context):
    """
    Fetch inventory CSV from a warehouse management system.

    In production, this would connect to the actual warehouse management system.
    For this implementation, we generate sample data.
    """
    ensure_data_directory()

    # Simulated warehouse data fetch
    # In production, this would be an API call or file transfer from WMS
    sample_data = [
        {'sku': f'{warehouse[:1].upper()}-SKU-{i:04d}', 'quantity': 100 + i * 5, 'location': warehouse}
        for i in range(1, 101)
    ]

    with open(output_file, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=['sku', 'quantity', 'location'])
        writer.writeheader()
        writer.writerows(sample_data)

    print(f"Fetched {len(sample_data)} records from {warehouse} warehouse to {output_file}")
    return output_file


def normalize_skus(warehouse: str, input_file: str, output_file: str, **context):
    """
    Normalize SKU formats for a warehouse inventory.

    Applies consistent SKU formatting rules across all warehouses.
    """
    ensure_data_directory()

    normalized_records = []

    with open(input_file, 'r', newline='') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Normalize SKU: uppercase, remove special characters, standardize format
            normalized_sku = row['sku'].upper().replace('-', '').strip()
            # Standardize to format: WH<WAREHOUSE>-SKU-XXXX
            normalized_sku = f"WH{warehouse[:1].upper()}-{normalized_sku[-4:]}"

            normalized_record = {
                'sku': normalized_sku,
                'quantity': int(row['quantity']),
                'location': row['location'],
                'original_sku': row['sku']
            }
            normalized_records.append(normalized_record)

    with open(output_file, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=['sku', 'quantity', 'location', 'original_sku'])
        writer.writeheader()
        writer.writerows(normalized_records)

    print(f"Normalized {len(normalized_records)} SKUs for {warehouse} warehouse")
    return output_file


def reconcile_all_inventories(**context):
    """
    Compare normalized warehouse inventories and detect discrepancies.

    Aggregates data from all warehouses and identifies:
    - SKUs present in some warehouses but not others
    - Quantity discrepancies for matching SKUs
    """
    ensure_data_directory()

    # Collect all inventory data
    all_inventories = {}
    warehouses = ['north', 'south', 'east', 'west']

    for warehouse in warehouses:
        file_path = WAREHOUSE_FILES[warehouse]['normalized']
        inventory = {}

        try:
            with open(file_path, 'r', newline='') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    sku = row['sku']
                    inventory[sku] = {
                        'quantity': int(row['quantity']),
                        'location': row['location'],
                        'original_sku': row.get('original_sku', sku)
                    }
            all_inventories[warehouse] = inventory
            print(f"Loaded {len(inventory)} records from {warehouse} warehouse")
        except FileNotFoundError:
            print(f"Warning: {warehouse} inventory file not found")
            all_inventories[warehouse] = {}

    # Find all unique SKUs across warehouses
    all_skus = set()
    for inventory in all_inventories.values():
        all_skus.update(inventory.keys())

    # Identify discrepancies
    discrepancies = []

    for sku in all_skus:
        sku_presence = {}
        quantities = {}

        for warehouse, inventory in all_inventories.items():
            if sku in inventory:
                sku_presence[warehouse] = True
                quantities[warehouse] = inventory[sku]['quantity']
            else:
                sku_presence[warehouse] = False
                quantities[warehouse] = 0

        # Check for discrepancies
        present_count = sum(sku_presence.values())
        quantity_values = list(quantities.values())

        if present_count < len(warehouses):
            # SKU missing from at least one warehouse
            discrepancies.append({
                'sku': sku,
                'discrepancy_type': 'MISSING',
                'details': f"Present in {present_count}/{len(warehouses)} warehouses",
                'north_qty': quantities.get('north', 0),
                'south_qty': quantities.get('south', 0),
                'east_qty': quantities.get('east', 0),
                'west_qty': quantities.get('west', 0),
            })
        elif len(set(quantity_values)) > 1:
            # Quantity mismatch across warehouses
            discrepancies.append({
                'sku': sku,
                'discrepancy_type': 'QUANTITY_MISMATCH',
                'details': f"Quantities: {quantities}",
                'north_qty': quantities['north'],
                'south_qty': quantities['south'],
                'east_qty': quantities['east'],
                'west_qty': quantities['west'],
            })

    # Write discrepancy report
    with open(DISCREPANCY_REPORT, 'w', newline='') as f:
        fieldnames = ['sku', 'discrepancy_type', 'details', 'north_qty', 'south_qty', 'east_qty', 'west_qty']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(discrepancies)

    print(f"Found {len(discrepancies)} discrepancies across all warehouses")
    print(f"Discrepancy report written to {DISCREPANCY_REPORT}")

    return DISCREPANCY_REPORT


def generate_final_report(**context):
    """
    Generate the final reconciliation report and recommendations.

    Creates a PDF summary of inventory discrepancies and recommendations.
    """
    ensure_data_directory()

    # Read discrepancy data
    discrepancies = []
    try:
        with open(DISCREPANCY_REPORT, 'r', newline='') as f:
            reader = csv.DictReader(f)
            discrepancies = list(reader)
    except FileNotFoundError:
        print("Warning: Discrepancy report not found, creating empty report")

    # Generate report content (simulated PDF generation)
    # In production, this would use a library like reportlab or weasyprint
    report_content = f"""
RETAIL INVENTORY RECONCILIATION REPORT
======================================
Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

SUMMARY
-------
Total Discrepancies Found: {len(discrepancies)}

DISCREPANCY BREAKDOWN
--------------------
"""

    missing_count = sum(1 for d in discrepancies if d['discrepancy_type'] == 'MISSING')
    mismatch_count = sum(1 for d in discrepancies if d['discrepancy_type'] == 'QUANTITY_MISMATCH')

    report_content += f"""
- Missing SKUs: {missing_count}
- Quantity Mismatches: {mismatch_count}

RECOMMENDATIONS
---------------
1. Review missing SKUs to determine if they should be added to affected warehouses.
2. Investigate quantity mismatches to identify data entry errors or sync issues.
3. Implement automated SKU synchronization across all warehouses.
4. Schedule regular reconciliation runs to catch discrepancies early.

END OF REPORT
"""

    # Write as text file (simulating PDF for demonstration)
    # In production, use reportlab or similar to generate actual PDF
    with open(FINAL_REPORT, 'w') as f:
        f.write(report_content)

    print(f"Final report generated at {FINAL_REPORT}")
    print(f"Total discrepancies: {len(discrepancies)}")

    return FINAL_REPORT


# Define the DAG
with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from warehouses, normalize SKUs, reconcile discrepancies, and generate reports',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation', 'fan-out-fan-in'],
) as dag:

    # Fan-out: Fetch tasks (parallel entry points)
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={
            'warehouse': 'north',
            'output_file': WAREHOUSE_FILES['north']['raw'],
        },
    )

    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={
            'warehouse': 'south',
            'output_file': WAREHOUSE_FILES['south']['raw'],
        },
    )

    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={
            'warehouse': 'east',
            'output_file': WAREHOUSE_FILES['east']['raw'],
        },
    )

    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={
            'warehouse': 'west',
            'output_file': WAREHOUSE_FILES['west']['raw'],
        },
    )

    # Normalize tasks (parallel processing)
    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'warehouse': 'north',
            'input_file': WAREHOUSE_FILES['north']['raw'],
            'output_file': WAREHOUSE_FILES['north']['normalized'],
        },
    )

    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'warehouse': 'south',
            'input_file': WAREHOUSE_FILES['south']['raw'],
            'output_file': WAREHOUSE_FILES['south']['normalized'],
        },
    )

    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'warehouse': 'east',
            'input_file': WAREHOUSE_FILES['east']['raw'],
            'output_file': WAREHOUSE_FILES['east']['normalized'],
        },
    )

    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'warehouse': 'west',
            'input_file': WAREHOUSE_FILES['west']['raw'],
            'output_file': WAREHOUSE_FILES['west']['normalized'],
        },
    )

    # Fan-in: Reconcile all inventories
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )

    # Final report generation
    final_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )

    # Define dependencies (fan-out/fan-in pattern)
    # Fetch -> Normalize (parallel chains)
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west

    # All normalize tasks must complete before reconcile (fan-in)
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile

    # Reconcile -> Final report
    reconcile >> final_report