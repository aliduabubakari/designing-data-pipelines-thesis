from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user_data(**context):
    """
    Process user data from API response
    """
    ti = context['ti']
    api_response = ti.xcom_pull(task_ids='get_user', key='return_value')
    
    if isinstance(api_response, str):
        user_data = json.loads(api_response)
    else:
        user_data = api_response
    
    user = user_data.get('data', {})
    
    processed_data = {
        'firstname': user.get('first_name', ''),
        'lastname': user.get('last_name', ''),
        'email': user.get('email', '')
    }
    
    ti.xcom_push(key='processed_data', value=processed_data)
    
    return processed_data

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    catchup=False,
    tags=['assignment', 'api', 'postgres'],
) as dag:
    
    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres_default',
        endpoint='api/users/2',
        method='GET',
        headers={'Content-Type': 'application/json'},
        response_filter=lambda response: response.text,
        log_response=True,
    )
    
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
    )
    
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                firstname VARCHAR(50),
                lastname VARCHAR(50),
                email VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )
    
    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres_default',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (
                '{{ ti.xcom_pull(task_ids="process_user", key="processed_data")["firstname"] }}',
                '{{ ti.xcom_pull(task_ids="process_user", key="processed_data")["lastname"] }}',
                '{{ ti.xcom_pull(task_ids="process_user", key="processed_data")["email"] }}'
            );
        """,
    )
    
    get_user >> process_user >> create_table >> insert_data