import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['assignment', 'training']
) as dag:

    def fetch_user_data(**kwargs):
        response = requests.get("https://reqres.in/api/users/2")
        response.raise_for_status()
        return response.json()

    def process_user_data(**kwargs):
        ti = kwargs['ti']
        user_data = ti.xcom_pull(task_ids='get_user')
        data = user_data.get('data', {})
        return {
            'firstname': data.get('first_name'),
            'lastname': data.get('last_name'),
            'email': data.get('email')
        }

    def insert_user_data(**kwargs):
        ti = kwargs['ti']
        data = ti.xcom_pull(task_ids='process_user')
        hook = PostgresHook(postgres_conn_id='postgres')
        sql = "INSERT INTO users (firstname, lastname, email) VALUES (%s, %s, %s);"
        hook.run(sql, parameters=(data['firstname'], data['lastname'], data['email']))

    get_user = PythonOperator(
        task_id='get_user',
        python_callable=fetch_user_data,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
    )

    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="CREATE TABLE IF NOT EXISTS users (firstname VARCHAR(255), lastname VARCHAR(255), email VARCHAR(255));",
    )

    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=insert_user_data,
    )

    get_user >> process_user >> create_table >> insert_data