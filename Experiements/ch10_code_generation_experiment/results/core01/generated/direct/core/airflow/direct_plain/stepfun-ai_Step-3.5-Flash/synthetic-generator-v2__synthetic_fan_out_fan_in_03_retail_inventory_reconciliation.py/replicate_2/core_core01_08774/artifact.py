import csv
import os
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# File paths for data artifacts
WAREHOUSE_FILES = {
    'north': 'warehouse_north_inventory.csv',
    'south': 'warehouse_south_inventory.csv',
    'east': 'warehouse_east_inventory.csv',
    'west': 'warehouse_west_inventory.csv',
}

NORMALIZED_FILES = {
    'north': 'normalized_north_inventory.csv',
    'south': 'normalized_south_inventory.csv',
    'east': 'normalized_east_inventory.csv',
    'west': 'normalized_west_inventory.csv',
}

DISCREPANCY_REPORT = 'inventory_discrepancies_report.csv'
FINAL_REPORT = 'retail_inventory_reconciliation_final.pdf'

def fetch_warehouse_csv(warehouse: str, output_file: str):
    """Fetch inventory CSV from warehouse management system."""
    # Simulate fetching from warehouse management system
    # In production, this would integrate with the actual WMS API/connector
    with open(output_file, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['sku', 'quantity', 'warehouse'])
        # Sample data - in production this comes from WMS
        sample_data = [
            ['SKU-001', 150, warehouse.upper()],
            ['SKU-002', 200, warehouse.upper()],
            ['SKU-003', 175, warehouse.upper()],
        ]
        writer.writerows(sample_data)
    print(f"Fetched {warehouse} warehouse inventory to {output_file}")

def normalize_skus(input_file: str, output_file: str, warehouse: str):
    """Normalize SKU formats (e.g., uppercase, standardized format)."""
    with open(input_file, 'r') as infile, open(output_file, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ['sku', 'quantity', 'warehouse']
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        
        for row in reader:
            # Normalize SKU: uppercase and remove hyphens
            normalized_sku = row['sku'].upper().replace('-', '')
            writer.writerow({
                'sku': normalized_sku,
                'quantity': row['quantity'],
                'warehouse': warehouse.upper()
            })
    print(f"Normalized {input_file} to {output_file}")

def reconcile_all_inventories(normalized_files: list, output_file: str):
    """Compare normalized inventories and detect discrepancies."""
    inventories = {}
    
    # Load all normalized inventories
    for warehouse, filepath in normalized_files.items():
        with open(filepath, 'r') as f:
            reader = csv.DictReader(f)
            inventories[warehouse] = {row['sku']: int(row['quantity']) for row in reader}
    
    # Find all unique SKUs across all warehouses
    all_skus = set()
    for inv in inventories.values():
        all_skus.update(inv.keys())
    
    # Compare quantities and find discrepancies
    discrepancies = []
    for sku in sorted(all_skus):
        quantities = []
        for warehouse in ['north', 'south', 'east', 'west']:
            qty = inventories[warehouse].get(sku, 0)
            quantities.append(qty)
        
        # If not all quantities are equal, record discrepancy
        if len(set(quantities)) > 1:
            discrepancies.append({
                'sku': sku,
                'north_qty': quantities[0],
                'south_qty': quantities[1],
                'east_qty': quantities[2],
                'west_qty': quantities[3],
                'max_qty': max(quantities),
                'min_qty': min(quantities),
                'variance': max(quantities) - min(quantities)
            })
    
    # Write discrepancy report
    with open(output_file, 'w', newline='') as f:
        if discrepancies:
            fieldnames = ['sku', 'north_qty', 'south_qty', 'east_qty', 'west_qty', 
                         'max_qty', 'min_qty', 'variance']
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(discrepancies)
        else:
            f.write("No discrepancies found across warehouses.\n")
    
    print(f"Reconciliation complete. Found {len(discrepancies)} discrepancies.")

def generate_final_report(discrepancy_file: str, output_file: str):
    """Generate final reconciliation report and recommendations."""
    with open(discrepancy_file, 'r') as f:
        content = f.read()
    
    # Simple report generation - in production this would create a proper PDF
    # Using text file with .pdf extension as placeholder
    report_lines = [
        "RETAIL INVENTORY RECONCILIATION FINAL REPORT",
        "=" * 50,
        "",
        "SUMMARY:",
        f"- Discrepancy data loaded from: {discrepancy_file}",
        "",
        "DETAILED FINDINGS:",
        content,
        "",
        "RECOMMENDATIONS:",
        "1. Investigate SKUs with high variance (>20 units)",
        "2. Audit warehouse counting procedures for discrepant items",
        "3. Implement automated SKU validation at all warehouses",
        "4. Review inventory transfer records between warehouses",
        "",
        "Report generated by: retail_inventory_reconciliation DAG",
        f"Output file: {output_file}"
    ]
    
    with open(output_file, 'w') as f:
        f.write('\n'.join(report_lines))
    
    print(f"Final report generated: {output_file}")

# Define the DAG
with DAG(
    'retail_inventory_reconciliation',
    default_args=default_args,
    description='Retail Inventory Reconciliation Pipeline',
    schedule_interval=None,  # Manual trigger or external scheduler
    catchup=False,
    start_date=days_ago(1),
    tags=['retail', 'inventory', 'reconciliation'],
) as dag:
    
    # Fan-out: Parallel fetch tasks for each warehouse
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse': 'north', 'output_file': WAREHOUSE_FILES['north']},
    )
    
    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse': 'south', 'output_file': WAREHOUSE_FILES['south']},
    )
    
    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse': 'east', 'output_file': WAREHOUSE_FILES['east']},
    )
    
    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse': 'west', 'output_file': WAREHOUSE_FILES['west']},
    )
    
    # Fan-out continuation: Parallel normalize tasks
    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_FILES['north'],
            'output_file': NORMALIZED_FILES['north'],
            'warehouse': 'north'
        },
    )
    
    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_FILES['south'],
            'output_file': NORMALIZED_FILES['south'],
            'warehouse': 'south'
        },
    )
    
    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_FILES['east'],
            'output_file': NORMALIZED_FILES['east'],
            'warehouse': 'east'
        },
    )
    
    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_FILES['west'],
            'output_file': NORMALIZED_FILES['west'],
            'warehouse': 'west'
        },
    )
    
    # Fan-in: Reconcile all normalized inventories
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
        op_kwargs={
            'normalized_files': NORMALIZED_FILES,
            'output_file': DISCREPANCY_REPORT
        },
    )
    
    # Final step: Generate summary report
    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
        op_kwargs={
            'discrepancy_file': DISCREPANCY_REPORT,
            'output_file': FINAL_REPORT
        },
    )
    
    # Define dependencies (fan-out/fan-in pattern)
    # Each fetch triggers its corresponding normalize
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west
    
    # All normalize tasks must complete before reconciliation
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile
    
    # Reconciliation must complete before final report
    reconcile >> generate_report