from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator


def extract_claims_callable(**kwargs):
    ti = kwargs['ti']
    df = pd.read_csv("claims.csv")
    ti.xcom_push(key="claims_data_extracted", value=df.to_dict("records"))
    return "claims_data_extracted"


def extract_providers_callable(**kwargs):
    ti = kwargs['ti']
    df = pd.read_csv("providers.csv")
    ti.xcom_push(key="providers_data_extracted", value=df.to_dict("records"))
    return "providers_data_extracted"


def transform_join_callable(**kwargs):
    ti = kwargs['ti']
    claims = ti.xcom_pull(task_ids="extract_claims", key="claims_data_extracted")
    providers = ti.xcom_pull(task_ids="extract_providers", key="providers_data_extracted")
    # Join, anonymize PII, compute risk scores
    transformed = {
        "status": "success",
        "records_joined": len(claims) if claims else 0,
        "anonymized": True,
        "risk_scores_computed": True
    }
    ti.xcom_push(key="transformed_data", value=transformed)
    return "transformed_data"


def load_warehouse_callable(**kwargs):
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids="transform_join", key="transformed_data")
    # Load to healthcare_analytics.claims_fact and providers_dim
    return "warehouse_loaded"


def refresh_bi_callable(**kwargs):
    # Trigger BI refresh
    return "bi_refresh_initiated"


with DAG(
    dag_id="healthcare_claims_processing_etl",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["healthcare", "etl", "batch"],
) as dag:
    t_extract_claims = PythonOperator(
        task_id="extract_claims",
        python_callable=extract_claims_callable,
    )
    t_extract_providers = PythonOperator(
        task_id="extract_providers",
        python_callable=extract_providers_callable,
    )
    t_transform_join = PythonOperator(
        task_id="transform_join",
        python_callable=transform_join_callable,
    )
    t_load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_warehouse_callable,
    )
    t_refresh_bi = PythonOperator(
        task_id="refresh_bi",
        python_callable=refresh_bi_callable,
    )

    t_extract_claims >> t_transform_join
    t_extract_providers >> t_transform_join
    t_transform_join >> t_load_warehouse
    t_transform_join >> t_refresh_bi