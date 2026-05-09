from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.sensors.http import HttpSensor


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_user_data(**context):
    response = requests.get('https://reqres.in/api/users/2')
    response.raise_for_status()
    user_data = response.json()['data']
    context['ti'].xcom_push(key='firstname', value=user_data['first_name'])
    context['ti'].xcom_push(key='lastname', value=user_data['last_name'])
    context['ti'].xcom_push(key='email', value=user_data['email'])


def insert_user_data(**context):
    ti = context['ti']
    firstname = ti.xcom_pull(key='firstname', task_ids='get_user')
    lastname = ti.xcom_pull(key='lastname', task_ids='get_user')
    email = ti.xcom_pull(key='email', task_ids='get_user')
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
        response_check=lambda response: response.status_code == 200,
        poke_interval=5,
        timeout=20,
    )

    get_user = PythonOperator(
        task_id='get_user',
        python_callable=fetch_user_data,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=lambda: None,  # Processing is done in get_user for simplicity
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
        sql=insert_user_data(),
    )

    check_api >> get_user >> process_user >> create_table >> insert_data