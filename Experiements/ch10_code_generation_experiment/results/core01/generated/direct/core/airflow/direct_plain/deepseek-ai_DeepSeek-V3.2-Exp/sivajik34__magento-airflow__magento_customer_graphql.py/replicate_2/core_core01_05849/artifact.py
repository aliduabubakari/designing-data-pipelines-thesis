import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def create_customer_request():
    """Prepare GraphQL mutation for customer creation."""
    mutation = """
    mutation {
        createCustomer(
            input: {
                firstname: "John",
                lastname: "Doe",
                email: "john.doe@example.com",
                password: "Airflow@123"
            }
        ) {
            customer {
                email
            }
        }
    }
    """
    return {'query': mutation}

def generate_token_request(**context):
    """Prepare GraphQL mutation for token generation."""
    # In a real scenario, we would extract customer_email from previous task
    # For this example, we use the hardcoded email
    email = "john.doe@example.com"
    mutation = f"""
    mutation {{
        generateCustomerToken(
            email: "{email}",
            password: "Airflow@123"
        ) {{
            token
        }}
    }}
    """
    return {'query': mutation}

def get_customer_info_request(**context):
    """Prepare GraphQL query for customer information."""
    # In a real scenario, we would extract token from previous task
    # For this example, we return a placeholder query
    query = """
    query {
        customer {
            firstname
            lastname
            email
        }
    }
    """
    return {'query': query}

def handle_http_response(response):
    """Process HTTP response and raise exception on error."""
    if response.status_code != 200:
        raise AirflowException(f"HTTP request failed with status {response.status_code}")
    
    result = response.json()
    if 'errors' in result:
        raise AirflowException(f"GraphQL errors: {result['errors']}")
    
    return result

def process_create_customer_response(**context):
    """Process response from create customer task."""
    ti = context['ti']
    response = ti.xcom_pull(task_ids='create_customer')
    result = handle_http_response(response)
    
    # Extract customer email from response
    customer_data = result.get('data', {}).get('createCustomer', {}).get('customer', {})
    customer_email = customer_data.get('email')
    
    if not customer_email:
        raise AirflowException("Customer email not found in response")
    
    # Store for downstream tasks
    ti.xcom_push(key='customer_email', value=customer_email)
    return customer_email

def process_generate_token_response(**context):
    """Process response from generate token task."""
    ti = context['ti']
    response = ti.xcom_pull(task_ids='generate_customer_token')
    result = handle_http_response(response)
    
    # Extract token from response
    token_data = result.get('data', {}).get('generateCustomerToken', {})
    customer_token = token_data.get('token')
    
    if not customer_token:
        raise AirflowException("Customer token not found in response")
    
    # Store for downstream tasks
    ti.xcom_push(key='customer_token', value=customer_token)
    return customer_token

def process_customer_info_response(**context):
    """Process response from get customer info task."""
    ti = context['ti']
    response = ti.xcom_pull(task_ids='get_customer_info')
    result = handle_http_response(response)
    
    # Extract customer info from response
    customer_info = result.get('data', {}).get('customer', {})
    
    if not customer_info:
        raise AirflowException("Customer information not found in response")
    
    # Store for downstream tasks
    ti.xcom_push(key='customer_info', value=customer_info)
    
    # Log customer info
    print(f"Customer Information: {json.dumps(customer_info, indent=2)}")
    return customer_info

with DAG(
    dag_id='magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['magento', 'graphql', 'customer'],
) as dag:

    # Task 1: Create Customer
    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data=create_customer_request,
        headers={'Content-Type': 'application/json'},
        response_check=lambda response: response.status_code == 200,
        extra_options={'timeout': 300},
    )

    process_create_customer = PythonOperator(
        task_id='process_create_customer_response',
        python_callable=process_create_customer_response,
    )

    # Task 2: Generate Customer Token
    generate_customer_token = SimpleHttpOperator(
        task_id='generate_customer_token',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data=generate_token_request,
        headers={'Content-Type': 'application/json'},
        response_check=lambda response: response.status_code == 200,
        extra_options={'timeout': 300},
    )

    process_generate_token = PythonOperator(
        task_id='process_generate_token_response',
        python_callable=process_generate_token_response,
    )

    # Task 3: Get Customer Info
    get_customer_info = SimpleHttpOperator(
        task_id='get_customer_info',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data=get_customer_info_request,
        headers={'Content-Type': 'application/json'},
        response_check=lambda response: response.status_code == 200,
        extra_options={'timeout': 300},
    )

    process_customer_info = PythonOperator(
        task_id='process_customer_info_response',
        python_callable=process_customer_info_response,
    )

    # Set up task dependencies
    create_customer >> process_create_customer >> generate_customer_token
    generate_customer_token >> process_generate_token >> get_customer_info
    get_customer_info >> process_customer_info