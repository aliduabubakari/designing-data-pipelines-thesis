from __future__ import annotations

import os
from datetime import datetime

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Create the DAG
with DAG(
    dag_id="retail_inventory_reconciliation",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Fetch inventory extracts from four warehouses, normalize SKU formats, "
                "reconcile discrepancies across all inventories, and generate both "
                "discrepancy and final summary reports.",
    tags=["retail", "inventory", "reconciliation"],
) as dag:
    
    # Task to fetch north warehouse inventory CSV
    def fetch_north_warehouse_csv():
        """Fetch the north warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        # In production, this would connect to the actual WMS API/FTP
        output_path = "/tmp/warehouse_north_inventory.csv"
        with open(output_path, "w") as f:
            f.write("sku,quantity,location\n")
            f.write("N001,100,North-A1\n")
            f.write("N002,200,North-B2\n")
        return output_path

    # Task to fetch south warehouse inventory CSV
    def fetch_south_warehouse_csv():
        """Fetch the south warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_south_inventory.csv"
        with open(output_path, "w") as f:
            f.write("sku,quantity,location\n")
            f.write("S001,150,South-C3\n")
            f.write("S002,250,South-D4\n")
        return output_path

    # Task to fetch east warehouse inventory CSV
    def fetch_east_warehouse_csv():
        """Fetch the east warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_east_inventory.csv"
        with open(output_path, "w") as f:
            f.write("sku,quantity,location\n")
            f.write("E001,120,East-E5\n")
            f.write("E002,180,East-F6\n")
        return output_path

    # Task to fetch west warehouse inventory CSV
    def fetch_west_warehouse_csv():
        """Fetch the west warehouse inventory CSV."""
        # Simulate fetching from warehouse management system
        output_path = "/tmp/warehouse_west_inventory.csv"
        with open(output_path, "w") as f:
            f.write("sku,quantity,location\n")
            f.write("W001,90,West-G7\n")
            f.write("W002,210,West-H8\n")
        return output_path

    # Task to normalize north warehouse SKUs
    def normalize_north_skus():
        """Normalize north-warehouse SKU formats."""
        import pandas as pd
        
        input_path = "/tmp/warehouse_north_inventory.csv"
        output_path = "/tmp/normalized_north_inventory.csv"
        
        # Read and normalize SKUs
        df = pd.read_csv(input_path)
        df["sku"] = df["sku"].str.upper().str.strip()
        df.to_csv(output_path, index=False)
        return output_path

    # Task to normalize south warehouse SKUs
    def normalize_south_skus():
        """Normalize south-warehouse SKU formats."""
        import pandas as pd
        
        input_path = "/tmp/warehouse_south_inventory.csv"
        output_path = "/tmp/normalized_south_inventory.csv"
        
        # Read and normalize SKUs
        df = pd.read_csv(input_path)
        df["sku"] = df["sku"].str.upper().str.strip()
        df.to_csv(output_path, index=False)
        return output_path

    # Task to normalize east warehouse SKUs
    def normalize_east_skus():
        """Normalize east-warehouse SKU formats."""
        import pandas as pd
        
        input_path = "/tmp/warehouse_east_inventory.csv"
        output_path = "/tmp/normalized_east_inventory.csv"
        
        # Read and normalize SKUs
        df = pd.read_csv(input_path)
        df["sku"] = df["sku"].str.upper().str.strip()
        df.to_csv(output_path, index=False)
        return output_path

    # Task to normalize west warehouse SKUs
    def normalize_west_skus():
        """Normalize west-warehouse SKU formats."""
        import pandas as pd
        
        input_path = "/tmp/warehouse_west_inventory.csv"
        output_path = "/tmp/normalized_west_inventory.csv"
        
        # Read and normalize SKUs
        df = pd.read_csv(input_path)
        df["sku"] = df["sku"].str.upper().str.strip()
        df.to_csv(output_path, index=False)
        return output_path

    # Task to reconcile all inventories
    def reconcile_all_inventories():
        """Compare normalized warehouse inventories and detect discrepancies."""
        import pandas as pd
        
        # Read all normalized inventory files
        north_df = pd.read_csv("/tmp/normalized_north_inventory.csv")
        south_df = pd.read_csv("/tmp/normalized_south_inventory.csv")
        east_df = pd.read_csv("/tmp/normalized_east_inventory.csv")
        west_df = pd.read_csv("/tmp/normalized_west_inventory.csv")
        
        # Add warehouse source
        north_df["warehouse"] = "north"
        south_df["warehouse"] = "south"
        east_df["warehouse"] = "east"
        west_df["warehouse"] = "west"
        
        # Combine all inventories
        all_inventory = pd.concat([north_df, south_df, east_df, west_df], ignore_index=True)
        
        # Find discrepancies (same SKU with different quantities)
        sku_groups = all_inventory.groupby("sku")
        discrepancies = []
        
        for sku, group in sku_groups:
            if len(group) > 1:
                quantities = group["quantity"].unique()
                if len(quantities) > 1:
                    for _, row in group.iterrows():
                        discrepancies.append({
                            "sku": sku,
                            "warehouse": row["warehouse"],
                            "quantity": row["quantity"],
                            "location": row["location"],
                            "discrepancy_flag": "YES"
                        })
        
        # Create discrepancies report
        if discrepancies:
            discrepancy_df = pd.DataFrame(discrepancies)
        else:
            discrepancy_df = pd.DataFrame(columns=["sku", "warehouse", "quantity", "location", "discrepancy_flag"])
        
        output_path = "/tmp/inventory_discrepancies_report.csv"
        discrepancy_df.to_csv(output_path, index=False)
        return output_path

    # Task to generate final report
    def generate_final_report():
        """Generate the final reconciliation report and recommendations."""
        import pandas as pd
        from reportlab.lib.pagesizes import letter
        from reportlab.pdfgen import canvas
        
        # Read discrepancies report
        discrepancies_path = "/tmp/inventory_discrepancies_report.csv"
        df = pd.read_csv(discrepancies_path)
        
        # Generate PDF report
        output_path = "/tmp/retail_inventory_reconciliation_final.pdf"
        c = canvas.Canvas(output_path, pagesize=letter)
        width, height = letter
        
        # Title
        c.setFont("Helvetica-Bold", 16)
        c.drawString(50, height - 50, "Retail Inventory Reconciliation Report")
        
        # Date
        c.setFont("Helvetica", 12)
        c.drawString(50, height - 80, f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        
        # Summary
        c.drawString(50, height - 120, "Summary:")
        c.drawString(70, height - 140, f"Total discrepancies found: {len(df)}")
        
        # Details
        if len(df) > 0:
            c.drawString(50, height - 180, "Discrepancy Details:")
            y_pos = height - 200
            for _, row in df.iterrows():
                c.setFont("Helvetica", 10)
                c.drawString(70, y_pos, f"SKU: {row['sku']} | Warehouse: {row['warehouse']} | Qty: {row['quantity']}")
                y_pos -= 20
                if y_pos < 50:
                    c.showPage()
                    y_pos = height - 50
        else:
            c.drawString(50, height - 180, "No discrepancies found. All inventories are reconciled.")
        
        c.save()
        return output_path

    # Define tasks
    fetch_north_task = PythonOperator(
        task_id="fetch_north_warehouse_csv",
        python_callable=fetch_north_warehouse_csv,
    )

    fetch_south_task = PythonOperator(
        task_id="fetch_south_warehouse_csv",
        python_callable=fetch_south_warehouse_csv,
    )

    fetch_east_task = PythonOperator(
        task_id="fetch_east_warehouse_csv",
        python_callable=fetch_east_warehouse_csv,
    )

    fetch_west_task = PythonOperator(
        task_id="fetch_west_warehouse_csv",
        python_callable=fetch_west_warehouse_csv,
    )

    normalize_north_task = PythonOperator(
        task_id="normalize_north_skus",
        python_callable=normalize_north_skus,
    )

    normalize_south_task = PythonOperator(
        task_id="normalize_south_skus",
        python_callable=normalize_south_skus,
    )

    normalize_east_task = PythonOperator(
        task_id="normalize_east_skus",
        python_callable=normalize_east_skus,
    )

    normalize_west_task = PythonOperator(
        task_id="normalize_west_skus",
        python_callable=normalize_west_skus,
    )

    reconcile_task = PythonOperator(
        task_id="reconcile_all_inventories",
        python_callable=reconcile_all_inventories,
    )

    generate_report_task = PythonOperator(
        task_id="generate_final_report",
        python_callable=generate_final_report,
    )

    # Define dependencies (fan-out/fan-in pattern)
    fetch_north_task >> normalize_north_task
    fetch_south_task >> normalize_south_task
    fetch_east_task >> normalize_east_task
    fetch_west_task >> normalize_west_task

    # All normalize tasks feed into reconcile
    [normalize_north_task, normalize_south_task, normalize_east_task, normalize_west_task] >> reconcile_task

    # Reconcile feeds into final report
    reconcile_task >> generate_report_task