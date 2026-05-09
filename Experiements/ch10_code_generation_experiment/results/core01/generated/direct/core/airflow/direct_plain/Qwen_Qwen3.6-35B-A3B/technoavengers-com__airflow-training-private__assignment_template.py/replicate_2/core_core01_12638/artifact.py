from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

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
    tags=['assignment', 'training'],
) as dag:

    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='http_api',
        endpoint='api/users/2',
        method='GET',
        do_xcom_push=True,
    )

    def process_user_callable(**context):
        ti = context['ti']
        response = ti.xcom_pull(task_ids='get_user')
        data = response.json()
        user_data = data.get('data', {})
        processed = {
            'firstname': user_data.get('first_name', ''),
            'lastname': user_data.get('last_name', ''),
            'email': user_data.get('email', '')
        }
        ti.xcom_push(key='processed_data', value=processed)
        return processed

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_callable,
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

    def get_insert_params(**context):
        ti = context['ti']
        processed = ti.xcom_pull(task_ids='process_user', key='processed_data')
        return {
            'firstname': processed.get('firstname', ''),
            'lastname': processed.get('lastname', ''),
            'email': processed.get('email', '')
        }

    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (%(firstname)s, %(lastname)s, %(email)s);
        """,
        parameters=get_insert_params,
    )

    get_user >> process_user >> create_table >> insert_data