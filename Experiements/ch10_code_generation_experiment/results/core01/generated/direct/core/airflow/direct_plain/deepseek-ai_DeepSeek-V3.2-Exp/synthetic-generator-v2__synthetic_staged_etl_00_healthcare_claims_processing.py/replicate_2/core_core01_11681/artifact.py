import datetime
import logging
from typing import Any, Dict

import pandas as pd
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime.datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def extract_claims_func(**kwargs) -> pd.DataFrame:
    """
    Extract patient claims from claims.csv.
    Returns DataFrame with claims data.
    """
    logger.info("Starting claims extraction")
    try:
        # In a real implementation, you would read from actual file path
        # claims_df = pd.read_csv("/path/to/claims.csv")
        claims_df = pd.DataFrame(
            {
                "claim_id": [1, 2, 3],
                "patient_id": [101, 102, 103],
                "provider_id": [201, 202, 203],
                "amount": [100.50, 200.75, 150.25],
                "date": ["2024-01-01", "2024-01-02", "2024-01-03"],
            }
        )
        logger.info(f"Extracted {len(claims_df)} claims")
        return claims_df
    except Exception as e:
        logger.error(f"Failed to extract claims: {e}")
        raise AirflowException(f"Claims extraction failed: {e}")


def extract_providers_func(**kwargs) -> pd.DataFrame:
    """
    Extract provider data from providers.csv.
    Returns DataFrame with providers data.
    """
    logger.info("Starting providers extraction")
    try:
        # In a real implementation, you would read from actual file path
        # providers_df = pd.read_csv("/path/to/providers.csv")
        providers_df = pd.DataFrame(
            {
                "provider_id": [201, 202, 203],
                "provider_name": ["Hospital A", "Clinic B", "Hospital C"],
                "specialty": ["Cardiology", "General", "Orthopedics"],
                "location": ["City X", "City Y", "City Z"],
            }
        )
        logger.info(f"Extracted {len(providers_df)} providers")
        return providers_df
    except Exception as e:
        logger.error(f"Failed to extract providers: {e}")
        raise AirflowException(f"Providers extraction failed: {e}")


def transform_join_func(
    claims_data: pd.DataFrame, providers_data: pd.DataFrame, **kwargs
) -> pd.DataFrame:
    """
    Join claims and providers, anonymize PII, and compute risk scores.
    Returns transformed DataFrame.
    """
    logger.info("Starting transformation and join")
    try:
        # Join claims and providers
        merged_df = pd.merge(
            claims_data, providers_data, on="provider_id", how="left"
        )

        # Anonymize PII (example: hash patient_id)
        merged_df["patient_id_hashed"] = merged_df["patient_id"].apply(
            lambda x: hash(str(x)) % 10000
        )

        # Compute risk scores (simple example based on amount)
        merged_df["risk_score"] = merged_df["amount"].apply(
            lambda x: "high" if x > 150 else "medium" if x > 100 else "low"
        )

        # Drop original patient_id column after anonymization
        merged_df = merged_df.drop(columns=["patient_id"])

        logger.info(f"Transformed {len(merged_df)} records")
        return merged_df
    except Exception as e:
        logger.error(f"Transformation failed: {e}")
        raise AirflowException(f"Transformation failed: {e}")


def load_warehouse_func(transformed_data: pd.DataFrame, **kwargs) -> None:
    """
    Load transformed results into analytics warehouse tables.
    """
    logger.info("Starting warehouse load")
    try:
        # In a real implementation, you would write to actual database
        # Example for claims_fact table
        claims_fact_data = transformed_data[
            ["claim_id", "provider_id", "amount", "date", "risk_score"]
        ].copy()

        # Example for providers_dim table
        providers_dim_data = transformed_data[
            ["provider_id", "provider_name", "specialty", "location"]
        ].drop_duplicates()

        logger.info(
            f"Loaded {len(claims_fact_data)} records to claims_fact table"
        )
        logger.info(
            f"Loaded {len(providers_dim_data)} records to providers_dim table"
        )

        # Simulate database write
        # In production, use SQLAlchemy, pandas.to_sql, or database-specific operator
        logger.info("Warehouse load completed successfully")
    except Exception as e:
        logger.error(f"Warehouse load failed: {e}")
        raise AirflowException(f"Warehouse load failed: {e}")


def refresh_bi_func(transformed_data: pd.DataFrame, **kwargs) -> None:
    """
    Trigger BI refresh after transformation completes.
    """
    logger.info("Starting BI refresh")
    try:
        # In a real implementation, you would call BI API or trigger refresh
        # Example: HTTP request to BI service
        import requests

        # This is a mock implementation
        bi_endpoint = "https://bi-service.example.com/refresh"
        # payload = {"dataset": "healthcare_claims", "rows": len(transformed_data)}
        # response = requests.post(bi_endpoint, json=payload)
        # response.raise_for_status()

        logger.info(
            f"BI refresh initiated for {len(transformed_data)} records"
        )
        logger.info("BI refresh completed successfully")
    except Exception as e:
        logger.error(f"BI refresh failed: {e}")
        raise AirflowException(f"BI refresh failed: {e}")


with DAG(
    dag_id="healthcare_claims_processing_etl",
    default_args=default_args,
    description="Healthcare Claims Processing ETL Pipeline",
    schedule_interval="@daily",
    catchup=False,
    tags=["healthcare", "etl", "batch", "staged_etl"],
) as dag:

    @task(task_id="extract_claims")
    def extract_claims_task():
        return extract_claims_func()

    @task(task_id="extract_providers")
    def extract_providers_task():
        return extract_providers_func()

    @task(task_id="transform_join")
    def transform_join_task(claims_data, providers_data):
        return transform_join_func(claims_data, providers_data)

    @task(task_id="load_warehouse")
    def load_warehouse_task(transformed_data):
        load_warehouse_func(transformed_data)

    @task(task_id="refresh_bi")
    def refresh_bi_task(transformed_data):
        refresh_bi_func(transformed_data)

    # Extract tasks
    claims_data = extract_claims_task()
    providers_data = extract_providers_task()

    # Transform task (depends on both extracts)
    transformed_data = transform_join_task(claims_data, providers_data)

    # Load tasks (both depend on transform, run in parallel)
    load_task = load_warehouse_task(transformed_data)
    refresh_task = refresh_bi_task(transformed_data)

    # Set dependencies
    chain([claims_data, providers_data], transformed_data, [load_task, refresh_task])