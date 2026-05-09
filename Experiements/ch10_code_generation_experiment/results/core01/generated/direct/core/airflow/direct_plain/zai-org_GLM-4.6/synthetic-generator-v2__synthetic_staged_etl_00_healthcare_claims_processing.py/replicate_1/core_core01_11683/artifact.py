from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2024, 1, 1, tz="UTC"),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def extract_claims_data():
    """Extract patient claims from the claims CSV file."""
    import pandas as pd
    import os
    
    # Simulate CSV extraction
    claims_file = "/opt/airflow/dags/data/claims.csv"
    if os.path.exists(claims_file):
        df = pd.read_csv(claims_file)
        # Store in XCom for downstream tasks
        return df.to_dict("records")
    else:
        # Create sample data if file doesn't exist
        sample_data = [
            {"claim_id": "C001", "patient_id": "P001", "provider_id": "PR001", "amount": 1500.00, "date": "2024-01-15"},
            {"claim_id": "C002", "patient_id": "P002", "provider_id": "PR002", "amount": 2300.50, "date": "2024-01-16"},
        ]
        return sample_data


def extract_providers_data():
    """Extract provider data from the providers CSV file."""
    import pandas as pd
    import os
    
    # Simulate CSV extraction
    providers_file = "/opt/airflow/dags/data/providers.csv"
    if os.path.exists(providers_file):
        df = pd.read_csv(providers_file)
        return df.to_dict("records")
    else:
        # Create sample data if file doesn't exist
        sample_data = [
            {"provider_id": "PR001", "name": "Dr. Smith", "specialty": "Cardiology", "location": "NYC"},
            {"provider_id": "PR002", "name": "Dr. Johnson", "specialty": "Neurology", "location": "Boston"},
        ]
        return sample_data


def transform_join_data(**context):
    """Join claims and providers, anonymize PII, and compute risk scores."""
    import pandas as pd
    import hashlib
    
    # Get data from previous tasks
    claims_data = context["task_instance"].xcom_pull(task_ids="extract_claims")
    providers_data = context["task_instance"].xcom_pull(task_ids="extract_providers")
    
    # Convert to DataFrames
    claims_df = pd.DataFrame(claims_data)
    providers_df = pd.DataFrame(providers_data)
    
    # Join the data
    joined_df = pd.merge(claims_df, providers_df, on="provider_id", how="left")
    
    # Anonymize PII (hash patient_id)
    joined_df["patient_id_hash"] = joined_df["patient_id"].apply(
        lambda x: hashlib.sha256(x.encode()).hexdigest()[:16]
    )
    joined_df.drop("patient_id", axis=1, inplace=True)
    
    # Compute risk scores (simple example based on amount)
    joined_df["risk_score"] = (joined_df["amount"] / 100).round(2)
    
    # Return transformed data
    return joined_df.to_dict("records")


def load_warehouse_data(**context):
    """Load transformed results into analytics warehouse tables."""
    import pandas as pd
    
    # Get transformed data
    transformed_data = context["task_instance"].xcom_pull(task_ids="transform_join")
    df = pd.DataFrame(transformed_data)
    
    # Prepare claims fact data
    claims_fact = df[["claim_id", "provider_id", "amount", "date", "risk_score", "patient_id_hash"]]
    
    # Prepare providers dimension data
    providers_dim = df[["provider_id", "name", "specialty", "location"]].drop_duplicates()
    
    # Store in XCom for database operations
    return {
        "claims_fact": claims_fact.to_dict("records"),
        "providers_dim": providers_dim.to_dict("records")
    }


with DAG(
    dag_id="healthcare_claims_processing_etl",
    doc_md="""
    ### Healthcare Claims Processing ETL Pipeline
    
    This pipeline extracts claims and provider data, joins and transforms them,
    then loads analytics tables and refreshes downstream BI reporting.
    """,
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["healthcare", "etl", "claims"],
) as dag:
    
    # Task 1: Extract claims data
    extract_claims = PythonOperator(
        task_id="extract_claims",
        python_callable=extract_claims_data,
        doc_md="Extract patient claims from the claims CSV file.",
    )
    
    # Task 2: Extract providers data
    extract_providers = PythonOperator(
        task_id="extract_providers",
        python_callable=extract_providers_data,
        doc_md="Extract provider data from the providers CSV file.",
    )
    
    # Task 3: Transform and join data
    transform_join = PythonOperator(
        task_id="transform_join",
        python_callable=transform_join_data,
        doc_md="Join claims and providers, anonymize PII, and compute risk scores.",
    )
    
    # Task 4: Load data to warehouse
    load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_warehouse_data,
        doc_md="Load transformed results into analytics warehouse tables.",
    )
    
    # Create tables in warehouse (using generic SQL)
    create_claims_fact_table = PostgresOperator(
        task_id="create_claims_fact_table",
        postgres_conn_id="postgres_default",
        sql="""
        CREATE TABLE IF NOT EXISTS healthcare_analytics.claims_fact (
            claim_id VARCHAR(50) PRIMARY KEY,
            provider_id VARCHAR(50),
            amount DECIMAL(10,2),
            date DATE,
            risk_score DECIMAL(5,2),
            patient_id_hash VARCHAR(16)
        );
        """,
    )
    
    create_providers_dim_table = PostgresOperator(
        task_id="create_providers_dim_table",
        postgres_conn_id="postgres_default",
        sql="""
        CREATE TABLE IF NOT EXISTS healthcare_analytics.providers_dim (
            provider_id VARCHAR(50) PRIMARY KEY,
            name VARCHAR(100),
            specialty VARCHAR(50),
            location VARCHAR(50)
        );
        """,
    )
    
    # Task 5: Refresh BI
    refresh_bi = SimpleHttpOperator(
        task_id="refresh_bi",
        http_conn_id="http_default",
        endpoint="/api/refresh",
        method="POST",
        data='{"source": "healthcare_claims", "action": "refresh"}',
        headers={"Content-Type": "application/json"},
        doc_md="Trigger BI refresh after the transformation stage completes.",
    )
    
    # Define task dependencies
    extract_claims >> transform_join
    extract_providers >> transform_join
    
    transform_join >> [load_warehouse, refresh_bi]
    
    # Ensure tables exist before loading
    load_warehouse >> [create_claims_fact_table, create_providers_dim_table]