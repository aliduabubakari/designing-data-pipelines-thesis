from datetime import datetime, timedelta
import json
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def get_user_func(**kwargs):
    """Fetch user data from external API."""
    url = "https://reqres.in/api/users/2"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    # Extracting the user object from the response structure
    user_data = data['data']
    # Push to XCom
    kwargs['ti'].xcom_push(key='user_data', value=user_data)

def process_user_func(**kwargs):
    """Process and transform user data from API response."""
    ti = kwargs['ti']
    user_data = ti.xcom_pull(task_ids='get_user', key='user_data')
    
    if not user_data:
        raise ValueError("No user data found in XCom")

    processed = {
        'firstname': user_data.get('first_name'),
        'lastname': user_data.get('last_name'),
        'email': f"{user_data.get('first_name').lower()}.{user_data.get('last_name').lower()}@example.com"
    }
    ti.xcom_push(key='processed_data', value=processed)

def insert_data_func(**kwargs):
    """Insert processed user data into PostgreSQL table using PostgresHook."""
    ti = kwargs['ti']
    processed = ti.xcom_pull(task_ids='process_user', key='processed_data')
    
    if not processed:
        raise ValueError("No processed data found in XCom")

    pg_hook = PostgresHook(postgres_conn_id='postgres')
    sql = """
        INSERT INTO users (firstname, lastname, email)
        VALUES (%s, %s, %s);
    """
    pg_hook.run(sql, parameters=(
        processed['firstname'],
        processed['lastname'],
        processed['email']
    ))

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['training', 'assignment'],
) as dag:

    get_user = PythonOperator(
        task_id='get_user',
        python_callable=get_user_func,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_func,
    )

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
        """,
    )

    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=insert_data_func,
    )

    get_user >> process_user >> create_table >> insert_data