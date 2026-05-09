from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import logging
import os

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# File paths for data artifacts
WAREHOUSE_NORTH_CSV = 'warehouse_north_inventory.csv'
WAREHOUSE_SOUTH_CSV = 'warehouse_south_inventory.csv'
WAREHOUSE_EAST_CSV = 'warehouse_east_inventory.csv'
WAREHOUSE_WEST_CSV = 'warehouse_west_inventory.csv'

NORMALIZED_NORTH_CSV = 'normalized_north_inventory.csv'
NORMALIZED_SOUTH_CSV = 'normalized_south_inventory.csv'
NORMALIZED_EAST_CSV = 'normalized_east_inventory.csv'
NORMALIZED_WEST_CSV = 'normalized_west_inventory.csv'

DISCREPANCIES_REPORT_CSV = 'inventory_discrepancies_report.csv'
FINAL_REPORT_PDF = 'retail_inventory_reconciliation_final.pdf'

def fetch_warehouse_inventory(warehouse_name: str, output_file: str, **context):
    """
    Fetch inventory CSV from warehouse management system.
    Simulates fetching data from external warehouse management system.
    """
    logging.info(f"Fetching {warehouse_name} warehouse inventory to {output_file}")
    # In production, this would integrate with warehouse management system API
    # For simulation, create a sample CSV file
    sample_data = f"sku,quantity,location\n{warehouse_name}_001,100,{warehouse_name}\n"
    with open(output_file, 'w') as f:
        f.write(sample_data)
    logging.info(f"Successfully fetched {warehouse_name} inventory")
    return output_file

def normalize_skus(input_file: str, output_file: str, warehouse_name: str, **context):
    """
    Normalize SKU formats from warehouse-specific format to standard format.
    """
    logging.info(f"Normalizing {warehouse_name} SKUs from {input_file} to {output_file}")
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input file {input_file} not found")
    
    # Read and normalize (simulate SKU normalization logic)
    normalized_lines = ["sku,quantity,location,warehouse_source\n"]
    with open(input_file, 'r') as f:
        lines = f.readlines()
        for line in lines[1:]:  # Skip header
            parts = line.strip().split(',')
            if len(parts) >= 2:
                sku = parts[0].upper().replace('-', '').replace('_', '')
                quantity = parts[1]
                location = parts[2] if len(parts) > 2 else 'unknown'
                normalized_lines.append(f"{sku},{quantity},{location},{warehouse_name}\n")
    
    with open(output_file, 'w') as f:
        f.writelines(normalized_lines)
    
    logging.info(f"Successfully normalized {warehouse_name} inventory")
    return output_file

def reconcile_all_inventories(normalized_files: list, output_file: str, **context):
    """
    Compare normalized warehouse inventories and detect discrepancies.
    """
    logging.info(f"Reconciling inventories from {normalized_files} to {output_file}")
    
    inventory_data = {}
    
    # Read all normalized files
    for file_path in normalized_files:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Normalized file {file_path} not found")
        
        warehouse_source = None
        with open(file_path, 'r') as f:
            lines = f.readlines()
            for line in lines[1:]:  # Skip header
                parts = line.strip().split(',')
                if len(parts) >= 4:
                    sku = parts[0]
                    quantity = int(parts[1])
                    warehouse_source = parts[3]
                    
                    if sku not in inventory_data:
                        inventory_data[sku] = {}
                    inventory_data[sku][warehouse_source] = quantity
    
    # Detect discrepancies
    discrepancies = ["sku,north_quantity,south_quantity,east_quantity,west_quantity,discrepancy_type\n"]
    
    for sku, warehouse_quantities in inventory_data.items():
        quantities = [
            warehouse_quantities.get('north', 0),
            warehouse_quantities.get('south', 0),
            warehouse_quantities.get('east', 0),
            warehouse_quantities.get('west', 0)
        ]
        
        # Check if quantities differ across warehouses
        if len(set(quantities)) > 1:
            max_qty = max(quantities)
            min_qty = min(quantities)
            discrepancy_type = f"range_{max_qty - min_qty}" if max_qty != min_qty else "missing"
            discrepancies.append(
                f"{sku},{warehouse_quantities.get('north', '')},"
                f"{warehouse_quantities.get('south', '')},"
                f"{warehouse_quantities.get('east', '')},"
                f"{warehouse_quantities.get('west', '')},"
                f"{discrepancy_type}\n"
            )
    
    with open(output_file, 'w') as f:
        f.writelines(discrepancies)
    
    logging.info(f"Found {len(discrepancies)-1} discrepancies")
    return output_file

def generate_final_report(discrepancies_file: str, output_file: str, **context):
    """
    Generate final reconciliation report and recommendations.
    """
    logging.info(f"Generating final report from {discrepancies_file} to {output_file}")
    
    if not os.path.exists(discrepancies_file):
        raise FileNotFoundError(f"Discrepancies file {discrepancies_file} not found")
    
    # Count discrepancies
    with open(discrepancies_file, 'r') as f:
        lines = f.readlines()
        discrepancy_count = len(lines) - 1  # Subtract header
    
    # Generate simple PDF-like report (in production would use PDF library)
    report_content = f"""Retail Inventory Reconciliation Final Report
=============================================
Total Discrepancies Found: {discrepancy_count}
Report Generated: {context['execution_date']}
Recommendations:
1. Investigate SKUs with quantity differences
2. Verify warehouse data entry processes
3. Consider automated reconciliation for high-value items
"""
    
    with open(output_file, 'w') as f:
        f.write(report_content)
    
    logging.info(f"Final report generated: {output_file}")
    return output_file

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
        python_callable=fetch_warehouse_inventory,
        op_kwargs={
            'warehouse_name': 'north',
            'output_file': WAREHOUSE_NORTH_CSV
        },
    )
    
    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_inventory,
        op_kwargs={
            'warehouse_name': 'south',
            'output_file': WAREHOUSE_SOUTH_CSV
        },
    )
    
    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_inventory,
        op_kwargs={
            'warehouse_name': 'east',
            'output_file': WAREHOUSE_EAST_CSV
        },
    )
    
    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_inventory,
        op_kwargs={
            'warehouse_name': 'west',
            'output_file': WAREHOUSE_WEST_CSV
        },
    )
    
    # Parallel normalize tasks (fan-out continuation)
    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_NORTH_CSV,
            'output_file': NORMALIZED_NORTH_CSV,
            'warehouse_name': 'north'
        },
    )
    
    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_SOUTH_CSV,
            'output_file': NORMALIZED_SOUTH_CSV,
            'warehouse_name': 'south'
        },
    )
    
    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_EAST_CSV,
            'output_file': NORMALIZED_EAST_CSV,
            'warehouse_name': 'east'
        },
    )
    
    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={
            'input_file': WAREHOUSE_WEST_CSV,
            'output_file': NORMALIZED_WEST_CSV,
            'warehouse_name': 'west'
        },
    )
    
    # Fan-in: Reconcile all normalized inventories
    reconcile_all = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
        op_kwargs={
            'normalized_files': [
                NORMALIZED_NORTH_CSV,
                NORMALIZED_SOUTH_CSV,
                NORMALIZED_EAST_CSV,
                NORMALIZED_WEST_CSV
            ],
            'output_file': DISCREPANCIES_REPORT_CSV
        },
    )
    
    # Final report generation
    generate_final = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
        op_kwargs={
            'discrepancies_file': DISCREPANCIES_REPORT_CSV,
            'output_file': FINAL_REPORT_PDF
        },
    )
    
    # Define dependencies (fan-out/fan-in pattern)
    # Fetch tasks run in parallel
    [fetch_north, fetch_south, fetch_east, fetch_west]
    
    # Each fetch triggers its corresponding normalize
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west
    
    # All normalize tasks trigger reconciliation (fan-in)
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile_all
    
    # Reconciliation triggers final report
    reconcile_all >> generate_final