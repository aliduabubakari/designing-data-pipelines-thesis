from __future__ import annotations

import os
from datetime import datetime

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": 300,  # 5 minutes
}

# Base directory for data files
DATA_DIR = "/tmp/retail_inventory"


def fetch_north_warehouse_csv(**context):
    """Fetch the north warehouse inventory CSV."""
    os.makedirs(DATA_DIR, exist_ok=True)
    # Simulate fetching from warehouse management system
    output_path = os.path.join(DATA_DIR, "warehouse_north_inventory.csv")
    with open(output_path, "w") as f:
        f.write("sku,quantity,location\n")
        f.write("N001,100,North\n")
        f.write("N002,200,North\n")
    return output_path


def fetch_south_warehouse_csv(**context):
    """Fetch the south warehouse inventory CSV."""
    os.makedirs(DATA_DIR, exist_ok=True)
    # Simulate fetching from warehouse management system
    output_path = os.path.join(DATA_DIR, "warehouse_south_inventory.csv")
    with open(output_path, "w") as f:
        f.write("sku,quantity,location\n")
        f.write("S001,150,South\n")
        f.write("S002,250,South\n")
    return output_path


def fetch_east_warehouse_csv(**context):
    """Fetch the east warehouse inventory CSV."""
    os.makedirs(DATA_DIR, exist_ok=True)
    # Simulate fetching from warehouse management system
    output_path = os.path.join(DATA_DIR, "warehouse_east_inventory.csv")
    with open(output_path, "w") as f:
        f.write("sku,quantity,location\n")
        f.write("E001,120,East\n")
        f.write("E002,180,East\n")
    return output_path


def fetch_west_warehouse_csv(**context):
    """Fetch the west warehouse inventory CSV."""
    os.makedirs(DATA_DIR, exist_ok=True)
    # Simulate fetching from warehouse management system
    output_path = os.path.join(DATA_DIR, "warehouse_west_inventory.csv")
    with open(output_path, "w") as f:
        f.write("sku,quantity,location\n")
        f.write("W001,90,West\n")
        f.write("W002,210,West\n")
    return output_path


def normalize_north_skus(**context):
    """Normalize north-warehouse SKU formats."""
    input_path = os.path.join(DATA_DIR, "warehouse_north_inventory.csv")
    output_path = os.path.join(DATA_DIR, "normalized_north_inventory.csv")
    
    # Simulate SKU normalization
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        lines = infile.readlines()
        outfile.write(lines[0])  # header
        for line in lines[1:]:
            # Example normalization: prefix with standardized format
            parts = line.strip().split(",")
            parts[0] = f"SKU-{parts[0]}"  # Normalize SKU format
            outfile.write(",".join(parts) + "\n")
    return output_path


def normalize_south_skus(**context):
    """Normalize south-warehouse SKU formats."""
    input_path = os.path.join(DATA_DIR, "warehouse_south_inventory.csv")
    output_path = os.path.join(DATA_DIR, "normalized_south_inventory.csv")
    
    # Simulate SKU normalization
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        lines = infile.readlines()
        outfile.write(lines[0])  # header
        for line in lines[1:]:
            # Example normalization: prefix with standardized format
            parts = line.strip().split(",")
            parts[0] = f"SKU-{parts[0]}"  # Normalize SKU format
            outfile.write(",".join(parts) + "\n")
    return output_path


def normalize_east_skus(**context):
    """Normalize east-warehouse SKU formats."""
    input_path = os.path.join(DATA_DIR, "warehouse_east_inventory.csv")
    output_path = os.path.join(DATA_DIR, "normalized_east_inventory.csv")
    
    # Simulate SKU normalization
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        lines = infile.readlines()
        outfile.write(lines[0])  # header
        for line in lines[1:]:
            # Example normalization: prefix with standardized format
            parts = line.strip().split(",")
            parts[0] = f"SKU-{parts[0]}"  # Normalize SKU format
            outfile.write(",".join(parts) + "\n")
    return output_path


def normalize_west_skus(**context):
    """Normalize west-warehouse SKU formats."""
    input_path = os.path.join(DATA_DIR, "warehouse_west_inventory.csv")
    output_path = os.path.join(DATA_DIR, "normalized_west_inventory.csv")
    
    # Simulate SKU normalization
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        lines = infile.readlines()
        outfile.write(lines[0])  # header
        for line in lines[1:]:
            # Example normalization: prefix with standardized format
            parts = line.strip().split(",")
            parts[0] = f"SKU-{parts[0]}"  # Normalize SKU format
            outfile.write(",".join(parts) + "\n")
    return output_path


def reconcile_all_inventories(**context):
    """Compare normalized warehouse inventories and detect discrepancies."""
    # Read all normalized inventory files
    inventories = {}
    for warehouse in ["north", "south", "east", "west"]:
        input_path = os.path.join(DATA_DIR, f"normalized_{warehouse}_inventory.csv")
        with open(input_path, "r") as f:
            lines = f.readlines()
            inventories[warehouse] = lines[1:]  # Skip header
    
    # Simulate reconciliation logic
    output_path = os.path.join(DATA_DIR, "inventory_discrepancies_report.csv")
    with open(output_path, "w") as f:
        f.write("sku,discrepancy_type,affected_warehouses\n")
        # Example discrepancy detection
        f.write("SKU-N001,quantity_mismatch,north,south\n")
        f.write("SKU-E001,location_mismatch,east,west\n")
    return output_path


def generate_final_report(**context):
    """Generate the final reconciliation report and recommendations."""
    input_path = os.path.join(DATA_DIR, "inventory_discrepancies_report.csv")
    output_path = os.path.join(DATA_DIR, "retail_inventory_reconciliation_final.pdf")
    
    # Simulate PDF generation (in reality, would use a PDF library)
    with open(input_path, "r") as infile:
        discrepancies = infile.readlines()
    
    # Create a simple text-based report (placeholder for PDF)
    with open(output_path.replace(".pdf", ".txt"), "w") as f:
        f.write("RETAIL INVENTORY RECONCILIATION REPORT\n")
        f.write("=" * 50 + "\n\n")
        f.write("Summary:\n")
        f.write(f"Total discrepancies found: {len(discrepancies) - 1}\n\n")
        f.write("Details:\n")
        for line in discrepancies[1:]:
            f.write(f"- {line.strip()}\n")
        f.write("\nRecommendations:\n")
        f.write("1. Review SKU normalization processes\n")
        f.write("2. Implement automated inventory sync\n")
        f.write("3. Schedule regular reconciliation checks\n")
    
    # Return the intended PDF path
    return output_path


with DAG(
    dag_id="retail_inventory_reconciliation",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Manual trigger as schedule is unknown
    catchup=False,
    default_args=default_args,
    description="Fetch inventory extracts from four warehouses, normalize SKU formats, reconcile discrepancies, and generate reports",
    tags=["retail", "inventory", "reconciliation"],
) as dag:
    
    # Fan-out: Fetch inventory from all warehouses (parallel)
    fetch_north = PythonOperator(
        task_id="fetch_north_warehouse_csv",
        python_callable=fetch_north_warehouse_csv,
    )
    
    fetch_south = PythonOperator(
        task_id="fetch_south_warehouse_csv",
        python_callable=fetch_south_warehouse_csv,
    )
    
    fetch_east = PythonOperator(
        task_id="fetch_east_warehouse_csv",
        python_callable=fetch_east_warehouse_csv,
    )
    
    fetch_west = PythonOperator(
        task_id="fetch_west_warehouse_csv",
        python_callable=fetch_west_warehouse_csv,
    )
    
    # Normalize SKUs for each warehouse (parallel)
    normalize_north = PythonOperator(
        task_id="normalize_north_skus",
        python_callable=normalize_north_skus,
    )
    
    normalize_south = PythonOperator(
        task_id="normalize_south_skus",
        python_callable=normalize_south_skus,
    )
    
    normalize_east = PythonOperator(
        task_id="normalize_east_skus",
        python_callable=normalize_east_skus,
    )
    
    normalize_west = PythonOperator(
        task_id="normalize_west_skus",
        python_callable=normalize_west_skus,
    )
    
    # Fan-in: Reconcile all inventories
    reconcile = PythonOperator(
        task_id="reconcile_all_inventories",
        python_callable=reconcile_all_inventories,
    )
    
    # Generate final report
    generate_report = PythonOperator(
        task_id="generate_final_report",
        python_callable=generate_final_report,
    )
    
    # Define dependencies
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west
    
    # All normalization tasks must complete before reconciliation
    [normalize_north, normalize_south, normalize_east, normalize_west] >> reconcile
    
    # Final report generation after reconciliation
    reconcile >> generate_report