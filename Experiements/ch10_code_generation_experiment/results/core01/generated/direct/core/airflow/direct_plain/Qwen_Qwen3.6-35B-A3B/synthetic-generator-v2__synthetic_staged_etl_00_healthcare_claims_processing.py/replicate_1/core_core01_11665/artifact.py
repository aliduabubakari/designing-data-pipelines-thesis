from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def extract_claims_callable(**context):
    """Extract patient claims from claims.csv."""
    # Simulate reading claims.csv and pushing to XCom
    claims_data = [
        {"claim_id": 101, "patient_id": "P001", "service_date": "2024-01-01", "amount": 150.0},
        {"claim_id": 102, "patient_id": "P002", "service_date": "2024-01-02", "amount": 200.0},
        {"claim_id": 103, "patient_id": "P003", "service_date": "2024-01-03", "amount": 350.0}
    ]
    context['task_instance'].xcom_push(key='claims_data_extracted', value=claims_data)
    print("extract_claims: Successfully extracted claims data.")


def extract_providers_callable(**context):
    """Extract provider data from providers.csv."""
    # Simulate reading providers.csv and pushing to XCom
    providers_data = [
        {"provider_id": "PRV001", "name": "City Hospital", "specialty": "General"},
        {"provider_id": "PRV002", "name": "General Clinic", "specialty": "Pediatrics"},
        {"provider_id": "PRV003", "name": "Specialty Center", "specialty": "Cardiology"}
    ]
    context['task_instance'].xcom_push(key='providers_data_extracted', value=providers_data)
    print("extract_providers: Successfully extracted provider data.")


def transform_join_callable(**context):
    """Join claims and providers, anonymize PII, and compute risk scores."""
    ti = context['task_instance']
    claims = ti.xcom_pull(task_ids='extract_claims', key='claims_data_extracted')
    providers = ti.xcom_pull(task_ids='extract_providers', key='providers_data_extracted')

    # Build lookup for providers
    provider_lookup = {p['provider_id']: p for p in providers}

    transformed_data = []
    for claim in claims:
        # Mock join logic (in production, use proper mapping keys)
        provider_key = claim['patient_id'].replace('P', 'PRV')
        provider_info = provider_lookup.get(provider_key, {})

        # Anonymize PII
        anonymized_patient = f"ANON_{claim['patient_id']}"

        # Compute risk score
        risk_score = claim['amount'] * 0.15

        transformed_record = {
            "claim_id": claim['claim_id'],
            "patient_id": anonymized_patient,
            "provider_name": provider_info.get('name', 'Unknown'),
            "amount": claim['amount'],
            "risk_score": risk_score
        }
        transformed_data.append(transformed_record)

    ti.xcom_push(key='transformed_data', value=transformed_data)
    print("transform_join: Successfully joined, anonymized, and scored data.")


def load_warehouse_callable(**context):
    """Load transformed results into analytics warehouse tables."""
    ti = context['task_instance']
    data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')

    # Simulate loading to healthcare_analytics.claims_fact and providers_dim
    print(f"load_warehouse: Loading {len(data)} records to healthcare_analytics.claims_fact")
    print("load_warehouse: Loading provider dimension data to healthcare_analytics.providers_dim")
    print("load_warehouse: Warehouse load complete.")


def refresh_bi_callable(**context):
    """Trigger BI refresh after transformation stage completes."""
    print("refresh_bi: Triggering downstream BI tools refresh...")
    print("refresh_bi: BI refresh initiated successfully.")


with DAG(
    dag_id='healthcare_claims_processing_etl',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
    },
    tags=['healthcare', 'etl', 'batch'],
    doc_md="""
    # Healthcare Claims Processing ETL Pipeline
    Extracts claims and provider data, joins and transforms them,
    then loads analytics tables and refreshes downstream BI reporting.
    """
) as dag:
    t_extract_claims = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims_callable,
    )

    t_extract_providers = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers_callable,
    )

    t_transform_join = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join_callable,
    )

    t_load_warehouse = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse_callable,
    )

    t_refresh_bi = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi_callable,
    )

    # Define explicit dependencies
    t_extract_claims >> t_transform_join
    t_extract_providers >> t_transform_join
    t_transform_join >> t_load_warehouse
    t_transform_join >> t_refresh_bi