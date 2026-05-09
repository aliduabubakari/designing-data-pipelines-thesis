from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user_data(**context):
    """
    Process and transform user data from API response.
    Extracts firstname, lastname, and email from the API response.
    """
    ti = context['ti']
    api_response_str = ti.xcom_pull(task_ids='get_user')
    api_response = json.loads(api_response_str)
    
    user_data = api_response.get('data', {})
    first_name = user_data.get('first_name', '')
    last_name = user_data.get('last_name', '')
    email = user_data.get('email', '')
    
    processed_data = {
        'firstname': first_name,
        'lastname': last_name,
        'email': email
    }
    
    ti.xcom_push(key='processed_data', value=processed_data)
    return processed_data

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['technoavengers', 'assignment'],
) as dag:

    get_user = SimpleHttpOperator(
        task_id='get_user',
        method='GET',
        endpoint='api/users/2',
        http_conn_id='reqres',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
        provide_context=True,
    )

    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                firstname VARCHAR(100),
                lastname VARCHAR(100),
                email VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (
                '{{ ti.xcom_pull(task_ids='process_user', key='processed_data')['firstname'] }}',
                '{{ ti.xcom_pull(task_ids='process_user', key='processed_data')['lastname'] }}',
                '{{ ti.xcom_pull(task_ids='process_user', key='processed_data')['email'] }}'
            );
        """,
    )

    get_user >> process_user >> create_table >> insert_data