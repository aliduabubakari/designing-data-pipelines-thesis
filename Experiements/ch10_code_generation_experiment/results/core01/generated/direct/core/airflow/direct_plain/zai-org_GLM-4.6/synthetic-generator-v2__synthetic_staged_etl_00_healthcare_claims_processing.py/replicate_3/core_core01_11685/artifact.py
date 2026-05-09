from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}

def extract_claims_callable():
    """Extract patient claims from the claims CSV file."""
    import pandas as pd
    import os
    
    # Simulate reading claims CSV
    claims_path = os.path.join(os.environ.get("DATA_PATH", "/opt/airflow/data"), "claims.csv")
    try:
        claims_df = pd.read_csv(claims_path)
        print(f"Extracted {len(claims_df)} claims records")
        # In a real implementation, this would be stored in XCom or a temporary location
        return claims_df.to_dict("records")
    except Exception as e:
        print(f"Error extracting claims: {e}")
        raise

def extract_providers_callable():
    """Extract provider data from the providers CSV file."""
    import pandas as pd
    import os
    
    # Simulate reading providers CSV
    providers_path = os.path.join(os.environ.get("DATA_PATH", "/opt/airflow/data"), "providers.csv")
    try:
        providers_df = pd.read_csv(providers_path)
        print(f"Extracted {len(providers_df)} provider records")
        # In a real implementation, this would be stored in XCom or a temporary location
        return providers_df.to_dict("records")
    except Exception as e:
        print(f"Error extracting providers: {e}")
        raise

def transform_join_callable(**kwargs):
    """Join claims and providers, anonymize PII, and compute risk scores."""
    import pandas as pd
    import hashlib
    
    # Get extracted data from previous tasks
    ti = kwargs["ti"]
    claims_data = ti.xcom_pull(task_ids="extract_claims")
    providers_data = ti.xcom_pull(task_ids="extract_providers")
    
    # Convert to DataFrames
    claims_df = pd.DataFrame(claims_data)
    providers_df = pd.DataFrame(providers_data)
    
    # Join claims and providers
    transformed_df = claims_df.merge(providers_df, on="provider_id", how="left")
    
    # Anonymize PII (simplified example)
    if "patient_name" in transformed_df.columns:
        transformed_df["patient_id_hash"] = transformed_df["patient_name"].apply(
            lambda x: hashlib.sha256(str(x).encode()).hexdigest()[:16]
        )
        transformed_df.drop("patient_name", axis=1, inplace=True)
    
    # Compute risk scores (simplified example)
    transformed_df["risk_score"] = (
        transformed_df.get("claim_amount", 0) * 0.1 +
        transformed_df.get("age", 0) * 0.05 +
        transformed_df.get("procedure_count", 0) * 0.2
    )
    
    print(f"Transformed {len(transformed_df)} records")
    return transformed_df.to_dict("records")

def load_warehouse_callable(**kwargs):
    """Load transformed results into analytics warehouse tables."""
    import pandas as pd
    
    # Get transformed data
    ti = kwargs["ti"]
    transformed_data = ti.xcom_pull(task_ids="transform_join")
    transformed_df = pd.DataFrame(transformed_data)
    
    # Split into fact and dimension tables
    claims_fact = transformed_df[[
        "claim_id", "patient_id_hash", "provider_id", 
        "claim_amount", "risk_score", "claim_date"
    ]].copy()
    
    providers_dim = transformed_df[[
        "provider_id", "provider_name", "specialty", "location"
    ]].drop_duplicates().copy()
    
    # Simulate loading to warehouse
    print(f"Loading {len(claims_fact)} records to healthcare_analytics.claims_fact")
    print(f"Loading {len(providers_dim)} records to healthcare_analytics.providers_dim")
    
    # In a real implementation, this would use a database connection
    # For example: claims_fact.to_sql("claims_fact", warehouse_conn, schema="healthcare_analytics")
    
    return {"claims_loaded": len(claims_fact), "providers_loaded": len(providers_dim)}

def refresh_bi_callable(**kwargs):
    """Trigger BI refresh after the transformation stage completes."""
    import requests
    
    # Get transformed data for context
    ti = kwargs["ti"]
    transformed_data = ti.xcom_pull(task_ids="transform_join")
    record_count = len(transformed_data)
    
    # Simulate BI refresh trigger
    bi_endpoint = os.environ.get("BI_REFRESH_ENDPOINT", "https://bi.example.com/api/refresh")
    
    try:
        # In a real implementation, this would make an actual HTTP request
        # response = requests.post(bi_endpoint, json={"record_count": record_count})
        # response.raise_for_status()
        
        print(f"Triggered BI refresh for {record_count} transformed records")
        print(f"BI refresh initiated at: {pendulum.now().isoformat()}")
        
        return {"bi_refresh_status": "initiated", "record_count": record_count}
    except Exception as e:
        print(f"Error triggering BI refresh: {e}")
        raise

with DAG(
    dag_id="healthcare_claims_processing_etl",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["healthcare", "etl", "batch"],
    description="Extract claims and provider data, join and transform them, then load analytics tables and refresh downstream BI reporting",
) as dag:
    
    extract_claims = PythonOperator(
        task_id="extract_claims",
        python_callable=extract_claims_callable,
    )
    
    extract_providers = PythonOperator(
        task_id="extract_providers",
        python_callable=extract_providers_callable,
    )
    
    transform_join = PythonOperator(
        task_id="transform_join",
        python_callable=transform_join_callable,
    )
    
    load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_warehouse_callable,
    )
    
    refresh_bi = PythonOperator(
        task_id="refresh_bi",
        python_callable=refresh_bi_callable,
    )
    
    # Define dependencies
    [extract_claims, extract_providers] >> transform_join
    transform_join >> [load_warehouse, refresh_bi]