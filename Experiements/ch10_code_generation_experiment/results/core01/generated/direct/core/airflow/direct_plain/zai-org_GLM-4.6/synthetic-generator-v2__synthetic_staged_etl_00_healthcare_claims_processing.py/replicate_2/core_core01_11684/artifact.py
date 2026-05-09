from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='healthcare_claims_processing_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Extract claims and provider data, join and transform them, then load analytics tables and refresh downstream BI reporting',
    tags=['healthcare', 'etl', 'batch'],
) as dag:
    
    def extract_claims(**context):
        """Extract patient claims from the claims CSV."""
        import pandas as pd
        import os
        
        # Simulate reading claims.csv
        claims_data = [
            {'claim_id': 'CLM001', 'patient_id': 'PAT001', 'provider_id': 'PROV001', 'amount': 1500.00, 'date': '2024-01-15'},
            {'claim_id': 'CLM002', 'patient_id': 'PAT002', 'provider_id': 'PROV002', 'amount': 2300.50, 'date': '2024-01-16'},
            {'claim_id': 'CLM003', 'patient_id': 'PAT003', 'provider_id': 'PROV001', 'amount': 850.00, 'date': '2024-01-17'},
        ]
        
        # Store extracted data in XCom for downstream tasks
        ti = context['task_instance']
        ti.xcom_push(key='claims_data_extracted', value=claims_data)
        
        print(f"Extracted {len(claims_data)} claims records")
        return claims_data
    
    def extract_providers(**context):
        """Extract provider data from the providers CSV."""
        import pandas as pd
        
        # Simulate reading providers.csv
        providers_data = [
            {'provider_id': 'PROV001', 'name': 'Dr. Smith', 'specialty': 'Cardiology', 'location': 'NYC'},
            {'provider_id': 'PROV002', 'name': 'Dr. Johnson', 'specialty': 'Orthopedics', 'location': 'Boston'},
            {'provider_id': 'PROV003', 'name': 'Dr. Williams', 'specialty': 'Neurology', 'location': 'Chicago'},
        ]
        
        # Store extracted data in XCom for downstream tasks
        ti = context['task_instance']
        ti.xcom_push(key='providers_data_extracted', value=providers_data)
        
        print(f"Extracted {len(providers_data)} provider records")
        return providers_data
    
    def transform_join(**context):
        """Join claims and providers, anonymize PII, and compute risk scores."""
        ti = context['task_instance']
        
        # Pull data from upstream tasks
        claims_data = ti.xcom_pull(task_ids='extract_claims', key='claims_data_extracted')
        providers_data = ti.xcom_pull(task_ids='extract_providers', key='providers_data_extracted')
        
        # Create provider lookup
        provider_lookup = {p['provider_id']: p for p in providers_data}
        
        # Join and transform data
        transformed_data = []
        for claim in claims_data:
            provider = provider_lookup.get(claim['provider_id'], {})
            
            # Anonymize PII by removing names
            if 'name' in provider:
                provider['name'] = 'ANONYMIZED'
            
            # Compute risk score (simple example based on amount)
            risk_score = min(100, claim['amount'] / 50)
            
            transformed_record = {
                'claim_id': claim['claim_id'],
                'patient_id': claim['patient_id'],
                'provider_id': claim['provider_id'],
                'provider_specialty': provider.get('specialty', 'Unknown'),
                'provider_location': provider.get('location', 'Unknown'),
                'amount': claim['amount'],
                'date': claim['date'],
                'risk_score': risk_score,
            }
            transformed_data.append(transformed_record)
        
        # Store transformed data in XCom
        ti.xcom_push(key='transformed_data', value=transformed_data)
        
        print(f"Transformed {len(transformed_data)} records with risk scores")
        return transformed_data
    
    def load_warehouse(**context):
        """Load transformed results into analytics warehouse tables."""
        ti = context['task_instance']
        transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
        
        # Simulate loading to warehouse tables
        claims_fact = []
        providers_dim = {}
        
        for record in transformed_data:
            # Prepare claims fact table data
            claims_fact.append({
                'claim_id': record['claim_id'],
                'patient_id': record['patient_id'],
                'provider_id': record['provider_id'],
                'amount': record['amount'],
                'date': record['date'],
                'risk_score': record['risk_score'],
            })
            
            # Prepare providers dimension data
            if record['provider_id'] not in providers_dim:
                providers_dim[record['provider_id']] = {
                    'provider_id': record['provider_id'],
                    'specialty': record['provider_specialty'],
                    'location': record['provider_location'],
                }
        
        # Simulate database insertion
        print(f"Loading {len(claims_fact)} records to healthcare_analytics.claims_fact")
        print(f"Loading {len(providers_dim)} records to healthcare_analytics.providers_dim")
        
        # Store results in XCom for potential downstream use
        ti.xcom_push(key='claims_fact_loaded', value=claims_fact)
        ti.xcom_push(key='providers_dim_loaded', value=list(providers_dim.values()))
        
        return {'claims_loaded': len(claims_fact), 'providers_loaded': len(providers_dim)}
    
    def refresh_bi(**context):
        """Trigger BI refresh after the transformation stage completes."""
        ti = context['task_instance']
        transformed_data = ti.xcom_pull(task_ids='transform_join', key='transformed_data')
        
        # Simulate BI refresh trigger
        print("Initiating BI refresh for healthcare analytics dashboard")
        print(f"BI refresh will process {len(transformed_data)} transformed records")
        
        # Store notification signal
        bi_refresh_signal = {
            'status': 'initiated',
            'timestamp': datetime.now().isoformat(),
            'record_count': len(transformed_data),
        }
        ti.xcom_push(key='bi_refresh_initiated', value=bi_refresh_signal)
        
        return bi_refresh_signal
    
    # Define tasks
    extract_claims_task = PythonOperator(
        task_id='extract_claims',
        python_callable=extract_claims,
    )
    
    extract_providers_task = PythonOperator(
        task_id='extract_providers',
        python_callable=extract_providers,
    )
    
    transform_join_task = PythonOperator(
        task_id='transform_join',
        python_callable=transform_join,
    )
    
    load_warehouse_task = PythonOperator(
        task_id='load_warehouse',
        python_callable=load_warehouse,
    )
    
    refresh_bi_task = PythonOperator(
        task_id='refresh_bi',
        python_callable=refresh_bi,
    )
    
    # Define dependencies
    extract_claims_task >> transform_join_task
    extract_providers_task >> transform_join_task
    transform_join_task >> [load_warehouse_task, refresh_bi_task]