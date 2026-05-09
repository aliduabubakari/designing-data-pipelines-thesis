from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import os

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'retail_inventory_reconciliation',
    default_args=default_args,
    description='Retail Inventory Reconciliation Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['retail', 'inventory', 'reconciliation'],
) as dag:

    def fetch_warehouse_csv(warehouse_name: str, **context):
        """Fetch inventory CSV from warehouse management system."""
        # Simulate fetching from warehouse management system
        # In production, this would integrate with the actual WMS API/connector
        output_file = f'warehouse_{warehouse_name}_inventory.csv'
        
        # Create sample data for demonstration
        sample_data = {
            'sku': [f'{warehouse_name.upper()}-{i:03d}' for i in range(1, 6)],
            'product_name': [f'Product {i}' for i in range(1, 6)],
            'quantity': [100, 200, 150, 300, 250],
            'last_updated': [datetime.now().strftime('%Y-%m-%d %H:%M:%S')] * 5
        }
        df = pd.DataFrame(sample_data)
        df.to_csv(output_file, index=False)
        print(f"Fetched {warehouse_name} warehouse inventory to {output_file}")
        return output_file

    def normalize_skus(warehouse_name: str, **context):
        """Normalize SKU formats for consistent reconciliation."""
        input_file = f'warehouse_{warehouse_name}_inventory.csv'
        output_file = f'normalized_{warehouse_name}_inventory.csv'
        
        # Read the fetched CSV
        df = pd.read_csv(input_file)
        
        # Normalize SKU: convert to uppercase, remove special characters, standardize format
        df['sku'] = df['sku'].str.upper().str.replace(r'[^A-Z0-9]', '', regex=True)
        df['sku'] = 'SKU-' + df['sku'].str.extract(r'([A-Z0-9]+)')[0]
        
        # Save normalized data
        df.to_csv(output_file, index=False)
        print(f"Normalized {warehouse_name} warehouse SKUs to {output_file}")
        return output_file

    def reconcile_all_inventories(**context):
        """Reconcile discrepancies across all normalized inventories."""
        normalized_files = [
            'normalized_north_inventory.csv',
            'normalized_south_inventory.csv',
            'normalized_east_inventory.csv',
            'normalized_west_inventory.csv'
        ]
        
        # Load all normalized inventories
        dataframes = []
        for file in normalized_files:
            if os.path.exists(file):
                df = pd.read_csv(file)
                warehouse = file.split('_')[1]  # Extract warehouse name
                df = df.rename(columns={'quantity': f'qty_{warehouse}'})
                dataframes.append(df[['sku', f'qty_{warehouse}']])
            else:
                raise FileNotFoundError(f"Normalized file not found: {file}")
        
        # Merge all dataframes on SKU
        reconciled = dataframes[0]
        for df in dataframes[1:]:
            reconciled = reconciled.merge(df, on='sku', how='outer')
        
        # Fill missing values with 0
        reconciled = reconciled.fillna(0)
        
        # Identify discrepancies: any SKU where quantities differ across warehouses
        quantity_columns = [col for col in reconciled.columns if col.startswith('qty_')]
        reconciled['discrepancy'] = reconciled[quantity_columns].nunique(axis=1) > 1
        
        # Save discrepancies report
        output_file = 'inventory_discrepancies_report.csv'
        reconciled.to_csv(output_file, index=False)
        print(f"Generated discrepancies report: {output_file}")
        return output_file

    def generate_final_report(**context):
        """Generate final reconciliation report and recommendations."""
        discrepancies_file = 'inventory_discrepancies_report.csv'
        output_file = 'retail_inventory_reconciliation_final.pdf'
        
        if not os.path.exists(discrepancies_file):
            raise FileNotFoundError(f"Discrepancies report not found: {discrepancies_file}")
        
        # Read discrepancies report
        df = pd.read_csv(discrepancies_file)
        
        # Generate summary statistics
        total_skus = len(df)
        discrepant_skus = df['discrepancy'].sum()
        
        # Create a simple text report (in production, this would generate a proper PDF)
        report_content = f"""
        RETAIL INVENTORY RECONCILIATION FINAL REPORT
        Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        
        SUMMARY:
        - Total unique SKUs: {total_skus}
        - Discrepant SKUs: {discrepant_skus}
        - Reconciliation status: {'ISSUES FOUND' if discrepant_skus > 0 else 'ALL MATCHED'}
        
        RECOMMENDATIONS:
        """
        
        if discrepant_skus > 0:
            discrepant_df = df[df['discrepancy']]
            report_content += "- Investigate the following SKUs with quantity differences:\n"
            for _, row in discrepant_df.iterrows():
                quantities = [f"{col.split('_')[1]}: {row[col]}" for col in row.index if col.startswith('qty_')]
                report_content += f"  * {row['sku']}: {' | '.join(quantities)}\n"
        else:
            report_content += "- All warehouse inventories match. No action required.\n"
        
        # Write report (as text file with .pdf extension for demonstration)
        with open(output_file, 'w') as f:
            f.write(report_content)
        
        print(f"Generated final report: {output_file}")
        return output_file

    # Create tasks for each warehouse fetch (parallel fan-out)
    fetch_north = PythonOperator(
        task_id='fetch_north_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'north'},
    )

    fetch_south = PythonOperator(
        task_id='fetch_south_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'south'},
    )

    fetch_east = PythonOperator(
        task_id='fetch_east_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'east'},
    )

    fetch_west = PythonOperator(
        task_id='fetch_west_warehouse_csv',
        python_callable=fetch_warehouse_csv,
        op_kwargs={'warehouse_name': 'west'},
    )

    # Create normalization tasks (parallel fan-out)
    normalize_north = PythonOperator(
        task_id='normalize_north_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'north'},
    )

    normalize_south = PythonOperator(
        task_id='normalize_south_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'south'},
    )

    normalize_east = PythonOperator(
        task_id='normalize_east_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'east'},
    )

    normalize_west = PythonOperator(
        task_id='normalize_west_skus',
        python_callable=normalize_skus,
        op_kwargs={'warehouse_name': 'west'},
    )

    # Reconciliation task (fan-in point)
    reconcile = PythonOperator(
        task_id='reconcile_all_inventories',
        python_callable=reconcile_all_inventories,
    )

    # Final report generation task
    generate_report = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
    )

    # Define dependencies (fan-out/fan-in pattern)
    # Fetch tasks trigger their respective normalization tasks
    fetch_north >> normalize_north
    fetch_south >> normalize_south
    fetch_east >> normalize_east
    fetch_west >> normalize_west

    # All normalization tasks trigger reconciliation
    normalize_north >> reconcile
    normalize_south >> reconcile
    normalize_east >> reconcile
    normalize_west >> reconcile

    # Reconciliation triggers final report
    reconcile >> generate_report