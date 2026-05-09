"""
Assignment Solution DAG

This DAG fetches user data from an external API, processes it, creates a PostgreSQL 
table, and inserts the processed data into the table.

Pipeline Steps:
1. get_user - Fetch user data from reqres API
2. process_user - Process and transform user data from API response
3. create_table - Create PostgreSQL table for storing user data
4. insert_data - Insert processed user data into PostgreSQL table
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
    Process user data from API response and extract firstname, lastname, email.
    
    Pulls the API response from XCom, parses the JSON data, and extracts
    user information (first_name, last_name, email) from the response.
    
    Returns:
        dict: Dictionary containing firstname, lastname, and email
    """
    ti = context['ti']
    api_response = ti.xcom_pull(task_ids='get_user')
    
    if not api_response:
        raise ValueError("No API response received from get_user task")
    
    try:
        data = json.loads(api_response)
        user_data = data.get('data', {})
        
        firstname = user_data.get('first_name', '')
        lastname = user_data.get('last_name', '')
        email = user_data.get('email', '')
        
        # Push processed data to XCom for downstream tasks
        ti.xcom_push(key='firstname', value=firstname)
        ti.xcom_push(key='lastname', value=lastname)
        ti.xcom_push(key='email', value=email)
        
        return {
            'firstname': firstname,
            'lastname': lastname,
            'email': email
        }
    except json.JSONDecodeError as e:
        raise ValueError(f"Failed to parse API response as JSON: {e}")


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
    )
    
    # Task 2: Process and transform user data from API response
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
    
    # Define task dependencies (linear topology)
    get_user >> process_user >> create_table >> insert_data