from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import SimpleHttpOperator
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user(**context):
    ti = context['ti']
    user_data_str = ti.xcom_pull(task_ids='get_user')
    user_data = json.loads(user_data_str)
    
    user = user_data['data']
    processed = {
        'firstname': user['first_name'],
        'lastname': user['last_name'],
        'email': user['email']
    }
    ti.xcom_push(key='processed_user', value=processed)

def insert_data_query(**context):
    ti = context['ti']
    processed = ti.xcom_pull(task_ids='process_user', key='processed_user')
    firstname = processed['firstname']
    lastname = processed['lastname']
    email = processed['email']
    
    return f"INSERT INTO users (firstname, lastname, email) VALUES ('{firstname}', '{lastname}', '{email}');"

with DAG(
    'assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['assignment'],
) as dag:

    check_api = HttpSensor(
        task_id='check_api',
        http_conn_id='reqres',
        endpoint='api/users/2',
        method='GET',
        timeout=20,
        poke_interval=5,
    )

    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres',
        endpoint='api/users/2',
        method='GET',
        response_filter=lambda response: response.text,
        log_response=True,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user,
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

    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql=insert_data_query,
    )

    check_api >> get_user >> process_user >> create_table >> insert_data