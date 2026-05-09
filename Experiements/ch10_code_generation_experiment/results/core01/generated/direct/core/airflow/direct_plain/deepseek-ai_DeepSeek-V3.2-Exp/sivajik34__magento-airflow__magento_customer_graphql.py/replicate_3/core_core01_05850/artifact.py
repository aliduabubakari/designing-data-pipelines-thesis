import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def create_customer_request():
    """Create customer GraphQL request payload."""
    return {
        "query": """
            mutation {
                createCustomer(input: {
                    firstname: "John",
                    lastname: "Doe",
                    email: "john.doe@example.com",
                    password: "Airflow@123"
                }) {
                    customer {
                        email
                    }
                }
            }
        """
    }

def generate_token_request(**context):
    """Generate customer token GraphQL request payload."""
    # In a real scenario, we would extract customer_email from previous task
    # For this example, we'll use the hardcoded email
    return {
        "query": """
            mutation {
                generateCustomerToken(email: "john.doe@example.com", password: "Airflow@123") {
                    token
                }
            }
        """
    }

def get_customer_info_request(**context):
    """Get customer info GraphQL request payload."""
    # In a real scenario, we would extract token from previous task
    # For this example, we'll use a placeholder
    return {
        "query": """
            query {
                customer {
                    firstname
                    lastname
                    email
                    created_at
                }
            }
        """
    }

def process_create_customer_response(response):
    """Process create customer response."""
    # Extract and return customer email
    try:
        data = json.loads(response)
        customer_email = data.get('data', {}).get('createCustomer', {}).get('customer', {}).get('email')
        return customer_email
    except Exception as e:
        print(f"Error processing create customer response: {e}")
        return None

def process_generate_token_response(response):
    """Process generate token response."""
    # Extract and return customer token
    try:
        data = json.loads(response)
        customer_token = data.get('data', {}).get('generateCustomerToken', {}).get('token')
        return customer_token
    except Exception as e:
        print(f"Error processing generate token response: {e}")
        return None

def process_customer_info_response(response):
    """Process customer info response."""
    # Extract and return customer info
    try:
        data = json.loads(response)
        customer_info = data.get('data', {}).get('customer')
        return customer_info
    except Exception as e:
        print(f"Error processing customer info response: {e}")
        return None

with DAG(
    dag_id='magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['magento', 'graphql', 'customer', 'e-commerce'],
) as dag:

    # Task 1: Create Customer
    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data="{{ ti.xcom_pull(task_ids='prepare_create_customer_payload') }}",
        headers={'Content-Type': 'application/json'},
        response_check=lambda response: response.status_code == 200,
        extra_options={'timeout': 300},
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Prepare payload for create customer
    prepare_create_customer_payload = PythonOperator(
        task_id='prepare_create_customer_payload',
        python_callable=lambda: json.dumps(create_customer_request()),
    )

    # Process create customer response
    process_create_customer = PythonOperator(
        task_id='process_create_customer_response',
        python_callable=lambda ti: process_create_customer_response(
            ti.xcom_pull(task_ids='create_customer')
        ),
    )

    # Task 2: Generate Customer Token
    generate_customer_token = SimpleHttpOperator(
        task_id='generate_customer_token',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data="{{ ti.xcom_pull(task_ids='prepare_generate_token_payload') }}",
        headers={'Content-Type': 'application/json'},
        response_check=lambda response: response.status_code == 200,
        extra_options={'timeout': 300},
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Prepare payload for generate token
    prepare_generate_token_payload = PythonOperator(
        task_id='prepare_generate_token_payload',
        python_callable=lambda ti: json.dumps(generate_token_request()),
    )

    # Process generate token response
    process_generate_token = PythonOperator(
        task_id='process_generate_token_response',
        python_callable=lambda ti: process_generate_token_response(
            ti.xcom_pull(task_ids='generate_customer_token')
        ),
    )

    # Task 3: Get Customer Info
    get_customer_info = SimpleHttpOperator(
        task_id='get_customer_info',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data="{{ ti.xcom_pull(task_ids='prepare_customer_info_payload') }}",
        headers={'Content-Type': 'application/json'},
        response_check=lambda response: response.status_code == 200,
        extra_options={'timeout': 300},
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    # Prepare payload for get customer info
    prepare_customer_info_payload = PythonOperator(
        task_id='prepare_customer_info_payload',
        python_callable=lambda ti: json.dumps(get_customer_info_request()),
    )

    # Process customer info response
    process_customer_info = PythonOperator(
        task_id='process_customer_info_response',
        python_callable=lambda ti: process_customer_info_response(
            ti.xcom_pull(task_ids='get_customer_info')
        ),
    )

    # Set up dependencies
    prepare_create_customer_payload >> create_customer >> process_create_customer
    process_create_customer >> prepare_generate_token_payload >> generate_customer_token >> process_generate_token
    process_generate_token >> prepare_customer_info_payload >> get_customer_info >> process_customer_info