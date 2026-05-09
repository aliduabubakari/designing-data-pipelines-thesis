import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user_data(**context):
    """
    Process and transform user data from API response
    """
    try:
        # Get the API response from XCom
        ti = context['ti']
        api_response = ti.xcom_pull(task_ids='get_user')
        
        # Extract user data from the response
        user_data = api_response.get('data', {})
        
        # Process the data
        firstname = user_data.get('first_name', '').strip()
        lastname = user_data.get('last_name', '').strip()
        email = user_data.get('email', '').strip()
        
        # Return processed data
        return {
            'firstname': firstname,
            'lastname': lastname,
            'email': email
        }
    except Exception as e:
        raise Exception(f"Error processing user data: {str(e)}")

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['technoavengers', 'assignment'],
) as dag:

    # Task 1: Fetch user data from external API
    get_user = SimpleHttpOperator(
        task_id='get_user',
        method='GET',
        http_conn_id='reqres_api',
        endpoint='api/users/2',
        response_filter=lambda response: json.loads(response.text),
        do_xcom_push=True,
        dag=dag,
    )

    # Task 2: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
        provide_context=True,
        dag=dag,
    )

    # Task 3: Create PostgreSQL table for storing user data
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                firstname VARCHAR(100) NOT NULL,
                lastname VARCHAR(100) NOT NULL,
                email VARCHAR(255) UNIQUE NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
        dag=dag,
    )

    # Task 4: Insert processed user data into PostgreSQL table
    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres_default',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (
                '{{ ti.xcom_pull(task_ids="process_user").firstname }}',
                '{{ ti.xcom_pull(task_ids="process_user").lastname }}',
                '{{ ti.xcom_pull(task_ids="process_user").email }}'
            )
            ON CONFLICT (email) DO UPDATE SET
                firstname = EXCLUDED.firstname,
                lastname = EXCLUDED.lastname;
        """,
        dag=dag,
    )

    # Set up task dependencies
    get_user >> process_user >> create_table >> insert_data