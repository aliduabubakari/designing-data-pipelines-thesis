from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable
import json
import logging

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
    'retries': 1,
    'retry_delay': None,
}

def process_user(**context):
    """Process and transform user data from API response"""
    ti = context['ti']
    # Pull the API response from get_user task
    api_response = ti.xcom_pull(task_ids='get_user')
    
    if not api_response:
        raise ValueError("No API response received from get_user task")
    
    try:
        # Parse JSON response
        user_data = json.loads(api_response)
        
        # Extract required fields (adjust based on actual API response structure)
        # Assuming response structure: {"data": {"first_name": "...", "last_name": "...", "email": "..."}}
        data = user_data.get('data', {})
        
        firstname = data.get('first_name', '')
        lastname = data.get('last_name', '')
        email = data.get('email', '')
        
        # Validate extracted data
        if not all([firstname, lastname, email]):
            logging.warning(f"Missing fields in user data: firstname={firstname}, lastname={lastname}, email={email}")
        
        # Return processed data as dictionary
        processed_data = {
            'firstname': firstname,
            'lastname': lastname,
            'email': email
        }
        
        # Push to XCom for downstream tasks
        return processed_data
        
    except json.JSONDecodeError as e:
        logging.error(f"Failed to parse API response as JSON: {e}")
        raise
    except Exception as e:
        logging.error(f"Error processing user data: {e}")
        raise

with DAG(
    'assignment_solution',
    default_args=default_args,
    description='Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data',
    schedule_interval='@daily',
    catchup=False,
    tags=['assignment', 'training'],
) as dag:
    
    # Step 1: Fetch user data from external API
    get_user = SimpleHttpOperator(
        task_id='get_user',
        endpoint='api/users/2',
        method='GET',
        http_conn_id='reqres',
        response_filter=lambda r: r.text,
        headers={'Content-Type': 'application/json'},
        do_xcom_push=True,
    )
    
    # Step 2: Process and transform user data
    process_user = PythonOperator(
        task_id='process_user',
        python_callable=process_user,
        provide_context=True,
        do_xcom_push=True,
    )
    
    # Step 3: Create PostgreSQL table
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                firstname VARCHAR(255),
                lastname VARCHAR(255),
                email VARCHAR(255) PRIMARY KEY
            );
        """,
    )
    
    # Step 4: Insert processed user data into PostgreSQL table
    insert_data = PostgresOperator(
        task_id='insert_data',
        postgres_conn_id='postgres',
        sql="""
            INSERT INTO users (firstname, lastname, email)
            VALUES (%(firstname)s, %(lastname)s, %(email)s)
            ON CONFLICT (email) DO UPDATE SET
                firstname = EXCLUDED.firstname,
                lastname = EXCLUDED.lastname;
        """,
        parameters={
            'firstname': "{{ ti.xcom_pull(task_ids='process_user', key='return_value')['firstname'] }}",
            'lastname': "{{ ti.xcom_pull(task_ids='process_user', key='return_value')['lastname'] }}",
            'email': "{{ ti.xcom_pull(task_ids='process_user', key='return_value')['email'] }}",
        },
    )
    
    # Define dependencies
    get_user >> process_user >> create_table >> insert_data