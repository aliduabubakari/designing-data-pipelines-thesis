from datetime import datetime, timedelta
import json
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_user_func(ti):
    """
    Processes and transforms user data from the API response.
    Expects the API response to be pushed to XCom by the get_user task.
    """
    # Pull the response from the get_user task
    api_response_raw = ti.xcom_pull(task_ids='get_user')
    
    if not api_response_raw:
        raise ValueError("No data received from get_user task")
    
    # Parse JSON if it's a string, otherwise assume it's a dict
    if isinstance(api_response_raw, str):
        data = json.loads(api_response_raw)
    else:
        data = api_response_raw

    # The reqres API structure for /api/users/2 is:
    # {"data": {"first_name": "...", "last_name": "...", "email": "..."}}
    user_data = data.get('data', {})
    
    if not user_data:
        raise ValueError("User data not found in API response")

    processed = {
        'firstname': user_data.get('first_name'),
        'lastname': user_data.get('last_name'),
        'email': user_data.get('email')
    }
    
    # Push processed data to XCom for the insert task
    ti.xcom_push(key='processed_user', value=processed)
    return processed

def insert_data_func(ti, postgres_conn_id):
    """
    Helper to facilitate dynamic SQL insertion using Python if complex logic is needed,
    but here we will use the processed data from XCom.
    """
    processed = ti.xcom_pull(task_ids='process_user', key='processed_user')
    if not processed:
        raise ValueError("No processed data found in XCom")
    
    # In a real production environment, one might use PostgresHook here.
    # For this implementation, we return the values to be used by a templated SQL or 
    # we can use a PythonOperator with PostgresHook to perform the actual insert.
    return processed

with DAG(
    dag_id='assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['training', 'assignment'],
) as dag:

    start = EmptyOperator(task_id='start')

    # 1. get_user: Fetch user data from external API
    # Using SimpleHttpOperator to hit reqres API
    get_user = SimpleHttpOperator(
        task_id='get_user',
        http_conn_id='reqres',  # Requires a connection defined in Airflow with base URL: https://reqres.in/
        endpoint='api/users/2',
        method='GET',
        response_filter=lambda response: response.json(),
        log_response=True
    )

    # 2. process_user: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user_func,
    )

    # 3. create_table: Create PostgreSQL table
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                firstname VARCHAR(255),
                lastname VARCHAR(255),
                email VARCHAR(255)
            );
        """
    )

    # 4. insert_data: Insert processed user data into PostgreSQL table
    # We use a PythonOperator with PostgresHook to handle the dynamic parameters from XCom
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    def insert_to_db_logic(ti, postgres_conn_id):
        processed = ti.xcom_pull(task_ids='process_user', key='processed_user')
        hook = PostgresHook(postgres_conn_id=postgres_conn_id)
        
        sql = "INSERT INTO users (firstname, lastname, email) VALUES (%s, %s, %s)"
        parameters = (processed['firstname'], processed['lastname'], processed['email'])
        
        hook.run(sql, parameters=parameters)

    insert_data = PythonOperator(
        task_id='insert_data',
        python_callable=insert_to_db_logic,
        op_kwargs={'postgres_conn_id': 'postgres'}
    )

    end = EmptyOperator(task_id='end')

    # Define Dependencies
    start >> get_user >> process_user >> create_table >> insert_data >> end