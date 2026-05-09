from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
import json

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1
}

def process_user_data(**kwargs):
    ti = kwargs['ti']
    response = ti.xcom_pull(task_ids='get_user')
    user_data = response.get('data', {})
    
    processed_data = {
        'firstname': user_data.get('first_name', ''),
        'lastname': user_data.get('last_name', ''),
        'email': user_data.get('email', '')
    }
    
    return processed_data

with DAG(
    'assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    catchup=False,
    tags=['technoavengers']
) as dag:

    get_user = SimpleHttpOperator(
        task_id='get_user',
        method='GET',
        endpoint='api/users/2',
        http_conn_id='reqres',
        response_filter=lambda response: json.loads(response.text),
        do_xcom_push=True
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
        provide_context=True
    )

    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                firstname VARCHAR(255),
                lastname VARCHAR(255),
                email VARCHAR(255)
            )
        """
    )

    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (
                '{{ ti.xcom_pull(task_ids='process_user')['firstname'] }}',
                '{{ ti.xcom_pull(task_ids='process_user')['lastname'] }}',
                '{{ ti.xcom_pull(task_ids='process_user')['email'] }}'
            )
        """
    )

    get_user >> process_user >> create_table >> insert_data