from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['assignment', 'training'],
) as dag:

    get_user = HttpOperator(
        task_id='get_user',
        http_conn_id='http_api',
        endpoint='api/users/2',
        method='GET',
        response_filter=lambda response: response.json(),
        do_xcom_push=True,
    )

    def process_user(**context):
        ti = context['ti']
        user_data = ti.xcom_pull(task_ids='get_user')
        if user_data and 'data' in user_data:
            data = user_data['data']
            return {
                'firstname': data.get('first_name', ''),
                'lastname': data.get('last_name', ''),
                'email': data.get('email', '')
            }
        return {'firstname': '', 'lastname': '', 'email': ''}

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user,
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

    get_user >> process_user >> create_table >> insert_data