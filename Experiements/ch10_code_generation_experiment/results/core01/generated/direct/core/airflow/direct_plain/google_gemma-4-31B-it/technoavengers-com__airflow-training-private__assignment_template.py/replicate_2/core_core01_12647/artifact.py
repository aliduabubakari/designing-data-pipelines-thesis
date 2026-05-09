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

    # Extract specific fields as requested
    processed = {
        'firstname': user_data.get('first_name'),
        'lastname': user_data.get('last_name'),
        'email': user_data.get('email')
    }
    return processed

def get_insert_sql(**kwargs):
    """
    Generates the SQL insert statement using processed data from XCom.
    """
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='process_user')
    
    # Using a parameterized approach via a formatted string for the PostgresOperator
    # Note: In production, use PostgresHook for better parameterization to avoid SQL injection
    sql = f"""
    INSERT INTO users (firstname, lastname, email) 
    VALUES ('{data['firstname']}', '{data['lastname']}', '{data['email']}');
    """
    return sql

with DAG(
    dag_id='technoavengers-com__airflow-training-private__assignment_template',
    default_args=default_args,
    description='assignment_solution: Fetches user data from API and inserts into Postgres',
    schedule_interval='@daily',
    catchup=False,
    tags=['assignment'],
) as dag:

    get_user = PythonOperator(
        task_id='get_user',
        python_callable=fetch_user_data,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=transform_user_data,
    )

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

    # To handle dynamic parameters in SQL, we use a PythonOperator to trigger the SQL 
    # or a template. Here we use a PythonOperator that executes the SQL via PostgresHook 
    # to ensure the dynamic parameters from process_user are handled correctly.
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    def execute_insert(**kwargs):
        ti = kwargs['ti']
        data = ti.xcom_pull(task_ids='process_user')
        pg_hook = PostgresHook(postgres_conn_id='postgres')
        
        insert_sql = "INSERT INTO users (firstname, lastname, email) VALUES (%s, %s, %s)"
        parameters = (data['firstname'], data['lastname'], data['email'])
        pg_hook.run(insert_sql, parameters=parameters)

    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=execute_insert,
    )

    # Define the linear topology
    get_user >> process_user >> create_table >> insert_data