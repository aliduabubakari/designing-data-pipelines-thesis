from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


# Define default_args as per pipeline description
default_args = {
    'owner': 'healthcare_etl',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
with DAG(
    dag_id='healthcare_claims_processing_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Healthcare Claims Processing ETL Pipeline',
    tags=['healthcare', 'etl', 'staged_etl'],
) as dag:

    def extract_claims_callable():
        # Simulate reading claims.csv and producing claims_data_extracted
        # In real use, this would read from a file system or object store
        import pandas as pd
        df = pd.read_csv('claims.csv')
        # Store in XCom or push to next task via file/db
        return df.to_json()  # Simplified serialization

    def extract_providers_callable():
        # Simulate reading providers.csv and producing providers_data_extracted
        import pandas as pd
        df = pd.read_csv('providers.csv')
        return df.to_json()

    def transform_join_callable(**context):
        # Pull data from upstream tasks
        ti = context['ti']
        claims_json = ti.xcom_pull(task_ids='extract_claims')
        providers_json = ti.xcom_pull(task_ids='extract_providers')

        import pandas as pd
        claims_df = pd.read_json(claims_json)
        providers_df = pd.read_json(providers_json)

        # Join, anonymize PII, compute risk scores (simplified)
        merged = claims_df.merge(providers_df, on='provider_id', how='inner')
        # Anonymization and risk scoring logic would go here
        return merged.to_json()

    def load_warehouse_callable(**context):
        ti = context['ti']
        transformed_json = ti.xcom_pull(task_ids='transform_join')
        import pandas as pd
        df = pd.read_json(transformed_json)

        # In practice, use a database hook to write to warehouse
        # e.g., PostgresHook, SnowflakeHook, etc.
        # Here we simulate loading
        print(f"Loaded {len(df)} records into warehouse tables.")

    def refresh_bi_callable(**context):
        ti = context['ti']
        transformed_json = ti.xcom_pull(task_ids='transform_join')
        # Simulate triggering a BI refresh (e.g., via API call)
        print("BI refresh initiated with transformed data.")


    # Define tasks
    extract_claims = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims_callable,
    )

    extract_providers = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers_callable,
    )

    transform_join = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join_callable,
    )

    load_warehouse = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse_callable,
    )

    refresh_bi = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi_callable,
    )

    # Set dependencies
    [extract_claims, extract_providers] >> transform_join
    transform_join >> [load_warehouse, refresh_bi]