"""
Assignment Solution DAG
Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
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
    # Pull the API response from XCom
    api_response = context['ti'].xcom_pull(task_ids='get_user')
    
    # Parse the JSON response
    data = json.loads(api_response)
    
    # Extract user information from the response
    user_data = data.get('data', {})
    firstname = user_data.get('first_name', '')
    lastname = user_data.get('last_name', '')
    email = user_data.get('email', '')
    
    # Push processed data to XCom for downstream tasks
    context['ti'].xcom_push(key='firstname', value=firstname)
    context['ti'].xcom_push(key='lastname', value=lastname)
    context['ti'].xcom_push(key='email', value=email)
    
    return {'firstname': firstname, 'lastname': lastname, 'email': email}


with DAG(
    'assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['assignment', 'training'],
) as dag:
    
    # Task 1: Fetch user data from external API
    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres',
        endpoint='api/users/2',
        method='GET',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )
    
    # Task 2: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
    )
    
    # Task 3: Create PostgreSQL table for storing user data
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                firstname VARCHAR(100),
                lastname VARCHAR(100),
                email VARCHAR(255)
            );
        """,
    )
    
    # Task 4: Insert processed user data into PostgreSQL table
    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (
                '{{ ti.xcom_pull(task_ids="process_user", key="firstname") }}',
                '{{ ti.xcom_pull(task_ids="process_user", key="lastname") }}',
                '{{ ti.xcom_pull(task_ids="process_user", key="email") }}'
            );
        """,
    )
    
    # Define task dependencies: get_user -> process_user -> create_table -> insert_data
    get_user >> process_user >> create_table >> insert_data