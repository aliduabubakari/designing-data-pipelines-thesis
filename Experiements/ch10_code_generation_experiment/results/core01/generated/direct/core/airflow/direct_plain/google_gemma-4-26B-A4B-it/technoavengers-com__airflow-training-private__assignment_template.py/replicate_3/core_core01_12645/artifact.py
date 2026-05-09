from datetime import datetime, timedelta
import json
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.http.operators.http import SimpleHttpOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user_func(**context):
    """
    Processes and transforms user data from the API response.
    Expects the API response to be pushed to XCom by the get_user task.
    """
    # Pull the response from the previous task (get_user)
    ti = context['ti']
    api_response_raw = ti.xcom_pull(task_ids='get_user')
    
    # Parse JSON if it's a string, otherwise assume it's a dict
    if isinstance(api_response_raw, str):
        data = json.loads(api_response_raw)
    else:
        data = api_response_raw

    # The reqres API structure for /api/users/2 returns a 'data' object
    user = data.get('data', {})
    
    if not user:
        raise ValueError("No user data found in API response")

    # Extracting fields as per requirements
    processed_data = {
        'firstname': user.get('first_name'),
        'lastname': user.get('last_name'),
        'email': user.get('email')
    }
    
    # Push processed data to XCom for the insert task
    ti.xcom_push(key='processed_user_data', value=processed_data)

def insert_data_func(**context):
    """
    Inserts processed user data into PostgreSQL using PostgresHook.
    """
    ti = context['ti']
    processed_data = ti.xcom_pull(task_ids='process_user', key='processed_user_data')
    
    if not processed_data:
        raise ValueError("No processed data found in XCom")

    pg_hook = PostgresHook(postgres_conn_id='postgres')
    
    sql = """
        INSERT INTO users (firstname, lastname, email)
        VALUES (%s, %s, %s);
    """
    parameters = (
        processed_data['firstname'],
        processed_data['lastname'],
        processed_data['email']
    )
    
    pg_hook.run(sql, parameters=parameters)

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['training', 'assignment'],
) as dag:

    # 1. get_user: Fetch user data from external API
    # Uses SimpleHttpOperator to perform GET request to reqres
    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres',
        endpoint='api/users/2',
        method='GET',
        response_filter=lambda response: response.text,
        log_response=True
    )

    # 2. process_user: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_func,
    )

    # 3. create_table: Create PostgreSQL table for storing user data
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                firstname VARCHAR(50),
                lastname VARCHAR(50),
                email VARCHAR(100)
            );
        """
    )

    # 4. insert_data: Insert processed user data into PostgreSQL table
    # Using PythonOperator with PostgresHook to handle dynamic parameters from XCom
    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=insert_data_func,
    )

    # Define dependencies
    get_user >> process_user >> create_table >> insert_data