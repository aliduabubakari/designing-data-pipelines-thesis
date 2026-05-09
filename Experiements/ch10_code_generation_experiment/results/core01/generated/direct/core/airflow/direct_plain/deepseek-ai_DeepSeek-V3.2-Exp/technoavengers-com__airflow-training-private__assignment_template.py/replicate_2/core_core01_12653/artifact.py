from datetime import datetime, timedelta
import json
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup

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
    Process and transform user data from API response.
    Extracts firstname, lastname, and email from the API response.
    """
    ti = context['ti']
    api_response_str = ti.xcom_pull(task_ids='get_user')
    
    if not api_response_str:
        raise ValueError("No API response data found")
    
    api_response = json.loads(api_response_str)
    
    # Extract user data from the API response structure
    user_data = api_response.get('data', {})
    
    firstname = user_data.get('first_name', '').strip()
    lastname = user_data.get('last_name', '').strip()
    email = user_data.get('email', '').strip()
    
    # Validate extracted data
    if not all([firstname, lastname, email]):
        raise ValueError("Missing required user data fields")
    
    # Return as dictionary to be used in SQL templating
    return {
        'firstname': firstname,
        'lastname': lastname,
        'email': email
    }

def insert_data_func(**context):
    """
    Insert processed user data into PostgreSQL table.
    Uses dynamic parameters from XCom.
    """
    ti = context['ti']
    processed_data = ti.xcom_pull(task_ids='process_user')
    
    if not processed_data:
        raise ValueError("No processed data found")
    
    firstname = processed_data['firstname']
    lastname = processed_data['lastname']
    email = processed_data['email']
    
    # Create SQL insert statement with parameters
    sql = """
    INSERT INTO users (firstname, lastname, email)
    VALUES (%s, %s, %s)
    """
    
    # Execute using PostgresHook
    pg_hook = PostgresHook(postgres_conn_id='postgres')
    pg_hook.run(sql, parameters=(firstname, lastname, email))
    
    return f"Inserted record for {firstname} {lastname}"

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['technoavengers', 'assignment'],
) as dag:
    
    # Task 1: Fetch user data from external API
    get_user = SimpleHttpOperator(
        task_id='get_user',
        method='GET',
        http_conn_id='reqres',
        endpoint='api/users/2',
        response_filter=lambda response: json.dumps(response.json()),
        log_response=True,
    )
    
    # Task 2: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_data,
        provide_context=True,
    )
    
    # Task 3: Create PostgreSQL table for storing user data
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            firstname VARCHAR(100) NOT NULL,
            lastname VARCHAR(100) NOT NULL,
            email VARCHAR(255) UNIQUE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
    )
    
    # Task 4: Insert processed user data into PostgreSQL table
    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=insert_data_func,
        provide_context=True,
    )
    
    # Define task dependencies
    get_user >> process_user >> create_table >> insert_data