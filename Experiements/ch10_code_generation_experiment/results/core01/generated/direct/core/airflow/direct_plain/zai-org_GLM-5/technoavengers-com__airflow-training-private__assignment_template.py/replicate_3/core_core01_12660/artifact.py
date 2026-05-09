from datetime import datetime, timedelta
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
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


def process_user_data(**context):
    """Process user data from API response and extract user details."""
    ti = context['ti']
    api_response = ti.xcom_pull(task_ids='get_user')

    if api_response:
        try:
            data = json.loads(api_response)
            user_data = data.get('data', {})

            firstname = user_data.get('first_name', '')
            lastname = user_data.get('last_name', '')
            email = user_data.get('email', '')

            ti.xcom_push(key='firstname', value=firstname)
            ti.xcom_push(key='lastname', value=lastname)
            ti.xcom_push(key='email', value=email)

            return {
                'firstname': firstname,
                'lastname': lastname,
                'email': email
            }
        except json.JSONDecodeError as e:
            raise ValueError(f"Failed to parse API response: {e}")
    raise ValueError("No API response received")


def insert_user_data(**context):
    """Insert processed user data into PostgreSQL table."""
    ti = context['ti']

    firstname = ti.xcom_pull(task_ids='process_user', key='firstname')
    lastname = ti.xcom_pull(task_ids='process_user', key='lastname')
    email = ti.xcom_pull(task_ids='process_user', key='email')

    postgres_hook = PostgresHook(postgres_conn_id='postgres')

    insert_query = """
    INSERT INTO users (firstname, lastname, email)
    VALUES (%s, %s, %s)
    """

    postgres_hook.run(insert_query, parameters=(firstname, lastname, email))


with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres',
        endpoint='api/users/2',
        method='GET',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
    )

    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            firstname VARCHAR(100),
            lastname VARCHAR(100),
            email VARCHAR(100)
        );
        """,
    )

    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=insert_user_data,
    )

    get_user >> process_user >> create_table >> insert_data