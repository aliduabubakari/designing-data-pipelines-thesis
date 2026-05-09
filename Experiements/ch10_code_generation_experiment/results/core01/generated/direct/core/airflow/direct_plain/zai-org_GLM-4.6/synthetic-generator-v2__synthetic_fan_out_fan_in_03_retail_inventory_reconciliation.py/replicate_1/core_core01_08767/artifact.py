import os
from datetime import datetime, timedelta
from typing import Dict, List

import pandas as pd
from airflow.decorators import dag, task
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "email": ["data-team@company.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

@dag(
    dag_id="retail_inventory_reconciliation",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["retail", "inventory", "reconciliation"],
    doc_md="""
    # Retail Inventory Reconciliation
    
    Fetch inventory extracts from four warehouses, normalize SKU formats, 
    reconcile discrepancies across all inventories, and generate both 
    discrepancy and final summary reports.
    """,
)
def retail_inventory_reconciliation_dag():
    """
    Retail Inventory Reconciliation DAG implementing fan-out/fan-in pattern.
    Fetches inventory from 4 warehouses, normalizes SKUs, reconciles discrepancies,
    and generates final reports.
    """

    @task
    def fetch_north_warehouse_csv() -> str:
        """Fetch the north warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_north_inventory.csv"
        
        # Create sample data for demonstration
        sample_data = pd.DataFrame({
            "sku": ["N-001", "N-002", "N-003"],
            "quantity": [100, 200, 150],
            "location": ["North-A1", "North-B2", "North-C3"]
        })
        sample_data.to_csv(output_path, index=False)
        
        return output_path

    @task
    def fetch_south_warehouse_csv() -> str:
        """Fetch the south warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_south_inventory.csv"
        
        # Create sample data for demonstration
        sample_data = pd.DataFrame({
            "sku": ["S-001", "S-002", "S-003"],
            "quantity": [120, 180, 160],
            "location": ["South-A1", "South-B2", "South-C3"]
        })
        sample_data.to_csv(output_path, index=False)
        
        return output_path

    @task
    def fetch_east_warehouse_csv() -> str:
        """Fetch the east warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_east_inventory.csv"
        
        # Create sample data for demonstration
        sample_data = pd.DataFrame({
            "sku": ["E-001", "E-002", "E-003"],
            "quantity": [90, 210, 140],
            "location": ["East-A1", "East-B2", "East-C3"]
        })
        sample_data.to_csv(output_path, index=False)
        
        return output_path

    @task
    def fetch_west_warehouse_csv() -> str:
        """Fetch the west warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_west_inventory.csv"
        
        # Create sample data for demonstration
        sample_data = pd.DataFrame({
            "sku": ["W-001", "W-002", "W-003"],
            "quantity": [110, 190, 170],
            "location": ["West-A1", "West-B2", "West-C3"]
        })
        sample_data.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_north_skus(input_path: str) -> str:
        """Normalize north-warehouse SKU formats."""
        df = pd.read_csv(input_path)
        
        # Normalize SKU format (remove prefix, standardize format)
        df["normalized_sku"] = df["sku"].str.replace("N-", "SKU-")
        
        output_path = "/tmp/normalized_north_inventory.csv"
        df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_south_skus(input_path: str) -> str:
        """Normalize south-warehouse SKU formats."""
        df = pd.read_csv(input_path)
        
        # Normalize SKU format (remove prefix, standardize format)
        df["normalized_sku"] = df["sku"].str.replace("S-", "SKU-")
        
        output_path = "/tmp/normalized_south_inventory.csv"
        df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_east_skus(input_path: str) -> str:
        """Normalize east-warehouse SKU formats."""
        df = pd.read_csv(input_path)
        
        # Normalize SKU format (remove prefix, standardize format)
        df["normalized_sku"] = df["sku"].str.replace("E-", "SKU-")
        
        output_path = "/tmp/normalized_east_inventory.csv"
        df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def normalize_west_skus(input_path: str) -> str:
        """Normalize west-warehouse SKU formats."""
        df = pd.read_csv(input_path)
        
        # Normalize SKU format (remove prefix, standardize format)
        df["normalized_sku"] = df["sku"].str.replace("W-", "SKU-")
        
        output_path = "/tmp/normalized_west_inventory.csv"
        df.to_csv(output_path, index=False)
        
        return output_path

    @task
    def reconcile_all_inventories(
        north_path: str,
        south_path: str,
        east_path: str,
        west_path: str
    ) -> str:
        """Compare normalized warehouse inventories and detect discrepancies."""
        # Load all normalized inventories
        north_df = pd.read_csv(north_path)
        south_df = pd.read_csv(south_path)
        east_df = pd.read_csv(east_path)
        west_df = pd.read_csv(west_path)
        
        # Combine all inventories
        all_inventories = pd.concat([
            north_df.assign(warehouse="North"),
            south_df.assign(warehouse="South"),
            east_df.assign(warehouse="East"),
            west_df.assign(warehouse="West")
        ])
        
        # Group by normalized SKU to find discrepancies
        sku_summary = all_inventories.groupby("normalized_sku").agg({
            "quantity": ["sum", "mean", "std"],
            "warehouse": lambda x: ", ".join(sorted(x.unique()))
        }).round(2)
        
        # Flag discrepancies (high standard deviation indicates inconsistency)
        discrepancies = sku_summary[sku_summary[("quantity", "std")] > 20].copy()
        discrepancies["discrepancy_type"] = "quantity_variance"
        
        # Prepare discrepancy report
        discrepancy_report = discrepancies.reset_index()
        discrepancy_report.columns = ["sku", "total_quantity", "avg_quantity", "std_deviation", "warehouses", "discrepancy_type"]
        
        output_path = "/tmp/inventory_discrepancies_report.csv"
        discrepancy_report.to_csv(output_path, index=False)
        
        return output_path

    @task
    def generate_final_report(discrepancy_path: str) -> str:
        """Generate the final reconciliation report and recommendations."""
        discrepancies = pd.read_csv(discrepancy_path)
        
        # Create a simple text-based report (in real scenario, this would generate PDF)
        report_content = f"""
RETAIL INVENTORY RECONCILIATION REPORT
Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

SUMMARY:
- Total SKUs with discrepancies: {len(discrepancies)}
- Average quantity variance: {discrepancies['std_deviation'].mean():.2f}

DISCREPANCIES FOUND:
{discrepancies.to_string(index=False)}

RECOMMENDATIONS:
1. Review SKUs with high quantity variance
2. Standardize inventory counting procedures across warehouses
3. Implement automated inventory synchronization
4. Schedule regular reconciliation cycles

END OF REPORT
        """
        
        # Save report as text file (simulating PDF generation)
        output_path = "/tmp/retail_inventory_reconciliation_final.txt"
        with open(output_path, "w") as f:
            f.write(report_content)
        
        return output_path

    # Define task dependencies (fan-out/fan-in pattern)
    # Fan-out: Fetch all warehouse inventories in parallel
    north_inventory = fetch_north_warehouse_csv()
    south_inventory = fetch_south_warehouse_csv()
    east_inventory = fetch_east_warehouse_csv()
    west_inventory = fetch_west_warehouse_csv()
    
    # Normalize each warehouse's SKUs
    north_normalized = normalize_north_skus(north_inventory)
    south_normalized = normalize_south_skus(south_inventory)
    east_normalized = normalize_east_skus(east_inventory)
    west_normalized = normalize_west_skus(west_inventory)
    
    # Fan-in: Reconcile all normalized inventories
    discrepancy_report = reconcile_all_inventories(
        north_path=north_normalized,
        south_path=south_normalized,
        east_path=east_normalized,
        west_path=west_normalized
    )
    
    # Generate final report
    final_report = generate_final_report(discrepancy_report)

# Instantiate the DAG
retail_inventory_reconciliation_dag()