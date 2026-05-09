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
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Base directory for data artifacts
DATA_DIR = '/tmp/retail_inventory'


def _ensure_data_dir():
    """Ensure the data directory exists."""
    os.makedirs(DATA_DIR, exist_ok=True)


def fetch_warehouse_csv(warehouse_name, **context):
    """
    Fetch warehouse inventory CSV from warehouse management system.
    Simulates connection to WMS and downloads inventory extract.
    """
    _ensure_data_dir()
    output_file = os.path.join(DATA_DIR, f'warehouse_{warehouse_name}_inventory.csv')
    
    # Simulate fetching from warehouse management system
    # In production, this would connect to actual WMS API/endpoint
    sample_inventory = [
        {'sku': f'{warehouse_name[:1].upper()}-SKU-001', 'product_name': 'Product A', 'quantity': 150, 'unit_cost': 25.99},
        {'sku': f'{warehouse_name[:1].upper()}-SKU-002', 'product_name': 'Product B', 'quantity': 300, 'unit_cost': 15.50},
        {'sku': f'{warehouse_name[:1].upper()}-SKU-003', 'product_name': 'Product C', 'quantity': 75, 'unit_cost': 42.00},
        {'sku': f'{warehouse_name[:1].upper()}-SKU-004', 'product_name': 'Product D', 'quantity': 200, 'unit_cost': 8.75},
    ]
    
    with open(output_file, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=['sku', 'product_name', 'quantity', 'unit_cost'])
        writer.writeheader()
        writer.writerows(sample_inventory)
    
    print(f"Fetched {warehouse_name} warehouse inventory to {output_file}")
    return output_file


def normalize_skus(warehouse_name, **context):
    """
    Normalize SKU formats for a warehouse inventory.
    Standardizes SKU naming convention across all warehouses.
    """
    _ensure_data_dir()
    input_file = os.path.join(DATA_DIR, f'warehouse_{warehouse_name}_inventory.csv')
    output_file = os.path.join(DATA_DIR, f'normalized_{warehouse_name}_inventory.csv')
    
    normalized_records = []
    
    with open(input_file, 'r', newline='') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Normalize SKU: uppercase, remove warehouse prefix, standardize format
            raw_sku = row['sku']
            # Extract numeric portion and create standardized SKU
            normalized_sku = 'STD-' + raw_sku.split('-')[-1].upper().zfill(6)
            
            normalized_record = {
                'normalized_sku': normalized_sku,
                'original_sku': raw_sku,
                'product_name': row['product_name'],
                'quantity': int(row['quantity']),
                'unit_cost': float(row['unit_cost']),
                'source_warehouse': warehouse_name.upper()
            }
            normalized_records.append(normalized_record)
    
    with open(output_file, 'w', newline='') as f:
        fieldnames = ['normalized_sku', 'original_sku', 'product_name', 'quantity', 'unit_cost', 'source_warehouse']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(normalized_records)
    
    print(f"Normalized {warehouse_name} warehouse SKUs to {output_file}")
    return output_file


def reconcile_all_inventories(**context):
    """
    Compare normalized warehouse inventories and detect discrepancies.
    Aggregates all inventory data and identifies quantity mismatches.
    """
    _ensure_data_dir()
    warehouses = ['north', 'south', 'east', 'west']
    
    all_inventory = {}
    
    # Load all normalized inventories
    for warehouse in warehouses:
        file_path = os.path.join(DATA_DIR, f'normalized_{warehouse}_inventory.csv')
        with open(file_path, 'r', newline='') as f:
            reader = csv.DictReader(f)
            for row in reader:
                sku = row['normalized_sku']
                if sku not in all_inventory:
                    all_inventory[sku] = {
                        'product_name': row['product_name'],
                        'quantities': {},
                        'unit_cost': float(row['unit_cost'])
                    }
                all_inventory[sku]['quantities'][warehouse.upper()] = int(row['quantity'])
    
    # Identify discrepancies
    discrepancies = []
    for sku, data in all_inventory.items():
        quantities = list(data['quantities'].values())
        max_qty = max(quantities)
        min_qty = min(quantities)
        variance = max_qty - min_qty
        
        if variance > 0:
            discrepancies.append({
                'sku': sku,
                'product_name': data['product_name'],
                'max_quantity': max_qty,
                'min_quantity': min_qty,
                'variance': variance,
                'warehouse_breakdown': str(data['quantities']),
                'discrepancy_type': 'QUANTITY_MISMATCH'
            })
    
    # Write discrepancies report
    output_file = os.path.join(DATA_DIR, 'inventory_discrepancies_report.csv')
    with open(output_file, 'w', newline='') as f:
        fieldnames = ['sku', 'product_name', 'max_quantity', 'min_quantity', 'variance', 'warehouse_breakdown', 'discrepancy_type']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(discrepancies)
    
    print(f"Reconciliation complete. Found {len(discrepancies)} discrepancies.")
    print(f"Discrepancies report saved to {output_file}")
    return output_file


def generate_final_report(**context):
    """
    Generate the final reconciliation report and recommendations.
    Creates a summary PDF with findings and action items.
    """
    _ensure_data_dir()
    input_file = os.path.join(DATA_DIR, 'inventory_discrepancies_report.csv')
    output_file = os.path.join(DATA_DIR, 'retail_inventory_reconciliation_final.pdf')
    
    # Read discrepancies
    discrepancies = []
    with open(input_file, 'r', newline='') as f:
        reader = csv.DictReader(f)
        discrepancies = list(reader)
    
    # Generate report content (text-based for simplicity, would use reportlab for actual PDF)
    report_lines = [
        '=' * 60,
        'RETAIL INVENTORY RECONCILIATION REPORT',
        '=' * 60,
        f'Generated: {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}',
        '',
        'SUMMARY',
        '-' * 40,
        f'Total SKUs with discrepancies: {len(discrepancies)}',
        '',
    ]
    
    if discrepancies:
        report_lines.append('DETAILED FINDINGS')
        report_lines.append('-' * 40)
        for disc in discrepancies:
            report_lines.append(f"SKU: {disc['sku']}")
            report_lines.append(f"  Product: {disc['product_name']}")
            report_lines.append(f"  Variance: {disc['variance']} units")
            report_lines.append(f"  Breakdown: {disc['warehouse_breakdown']}")
            report_lines.append('')
        
        report_lines.append('RECOMMENDATIONS')
        report_lines.append('-' * 40)
        report_lines.append('1. Investigate quantity variances across warehouses')
        report_lines.append('2. Verify physical inventory counts for affected SKUs')
        report_lines.append('3. Update inventory management system records')
        report_lines.append('4. Schedule follow-up reconciliation in 30 days')
    else:
        report_lines.append('No discrepancies found. All inventories are reconciled.')
    
    report_lines.append('')
    report_lines.append('=' * 60)
    report_lines.append('END OF REPORT')
    report_lines.append('=' * 60)
    
    # Write report (as text file with .pdf extension for this implementation)
    # In production, use reportlab or similar library for actual PDF generation
    with open(output_file, 'w') as f:
        f.write('\n'.join(report_lines))
    
    print(f"Final report generated at {output_file}")
    return output_file


# Define the DAG
with DAG(
    dag_id='retail_inventory_reconciliation',
    default_args=default_args,
    description='Fetch inventory extracts from four warehouses, normalize SKU formats, reconcile discrepancies, and generate reports',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation', 'fan_out_fan_in'],
) as dag:

    # Fan-out: Fetch tasks (parallel entry points)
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

    # Normalize tasks (one per warehouse)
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

    # Fan-in: Reconciliation task
    reconcile_all_inventories = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )

    # Final report generation
    generate_final_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )

    # Define explicit dependencies
    # Fan-out: Each fetch feeds into its corresponding normalize task
    fetch_north_warehouse_csv >> normalize_north_skus
    fetch_south_warehouse_csv >> normalize_south_skus
    fetch_east_warehouse_csv >> normalize_east_skus
    fetch_west_warehouse_csv >> normalize_west_skus

    # Fan-in: All normalize tasks must complete before reconciliation
    [normalize_north_skus, normalize_south_skus, normalize_east_skus, normalize_west_skus] >> reconcile_all_inventories

    # Final report depends on reconciliation
    reconcile_all_inventories >> generate_final_report