import json
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_user_data(**kwargs):
    """
    Fetches user data from the reqres API.
    """
    url = "https://reqres.in/api/users/2"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json().get('data', {})
    # Push to XCom for the next task
    return data

def transform_user_data(**kwargs):
    """
    Processes and transforms user data from the API response.
    """
    ti = kwargs['ti']
    user_data = ti.xcom_pull(task_ids='get_user')
    
    if not user_data:
        raise ValueError("No user data received from get_user task")

    # Extracting specific fields as requested
    processed = {
        'firstname': user_data.get('first_name'),
        'lastname': user_data.get('last_name'),
        'email': user_data.get('email')
    }
    return processed

with DAG(
    dag_id='technoavengers-com__airflow-training-private__assignment_template',
    name='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    catchup=False,
    tags=['assignment', 'training'],
) as dag:

    # 1. get_user: Fetch user data from external API
    get_user = PythonOperator(
        task_id='get_user',
        python_callable=fetch_user_data,
    )

    # 2. process_user: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=transform_user_data,
    )

    # 3. create_table: Create PostgreSQL table
    # Assumes a connection named 'postgres' is configured in Airflow
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                firstname VARCHAR(255),
                lastname VARCHAR(255),
                email VARCHAR(255)
            );
        """,
    )

    # 4. insert_data: Insert processed user data into PostgreSQL table
    # Using Jinja templating to pull processed data from XCom
    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
            INSERT INTO users (firstname, lastname, email) 
            VALUES (
                '{{ ti.xcom_pull(task_ids="process_user")["firstname"] }}', 
                '{{ ti.xcom_pull(task_ids="process_user")["lastname"] }}', 
                '{{ ti.xcom_pull(task_ids="process_user")["email"] }}'
            );
        """,
    )

    # Define the linear topology
    get_user >> process_user >> create_table >> insert_data