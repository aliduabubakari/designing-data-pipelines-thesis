from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user_data(ti):
    """Extract and transform user data from API response"""
    api_response = ti.xcom_pull(task_ids='get_user')
    if not api_response:
        raise ValueError("No API response received")
    
    import json
    user_data = json.loads(api_response)
    
    # Extract required fields from response structure
    firstname = user_data.get('data', {}).get('first_name', '')
    lastname = user_data.get('data', {}).get('last_name', '')
    email = user_data.get('data', {}).get('email', '')
    
    # Validate extracted data
    if not all([firstname, lastname, email]):
        raise ValueError("Missing required user data fields")
    
    # Push processed data to XCom for downstream tasks
    ti.xcom_push(key='firstname', value=firstname)
    ti.xcom_push(key='lastname', value=lastname)
    ti.xcom_push(key='email', value=email)
    
    return {
        'firstname': firstname,
        'lastname': lastname,
        'email': email
    }

with DAG(
    'assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    catchup=False,
    tags=['assignment', 'training'],
) as dag:

    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres_api',
        endpoint='api/users/2',
        method='GET',
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
        provide_context=True,
    )

    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            firstname VARCHAR(100) NOT NULL,
            lastname VARCHAR(100) NOT NULL,
            email VARCHAR(255) NOT NULL PRIMARY KEY
        );
        """,
    )

    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
        INSERT INTO users (firstname, lastname, email)
        VALUES (
            '{{ ti.xcom_pull(task_ids="process_user", key="firstname") }}',
            '{{ ti.xcom_pull(task_ids="process_user", key="lastname") }}',
            '{{ ti.xcom_pull(task_ids="process_user", key="email") }}'
        )
        ON CONFLICT (email) DO NOTHING;
        """,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # Define dependencies
    get_user >> process_user >> create_table >> insert_data