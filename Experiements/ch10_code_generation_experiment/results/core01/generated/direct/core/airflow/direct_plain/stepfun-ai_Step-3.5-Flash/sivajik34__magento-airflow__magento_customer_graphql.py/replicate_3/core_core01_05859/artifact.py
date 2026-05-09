from datetime import datetime, timedelta
import requests
import json
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

def create_customer(**context):
    """
    Create a new customer in Magento using GraphQL mutation.
    Returns the customer email for downstream tasks.
    """
    # Get Magento connection
    conn = BaseHook.get_connection('magento_default')
    base_url = conn.host
    if not base_url.endswith('/'):
        base_url += '/'
    graphql_url = base_url + 'graphql'
    
    mutation = """
        mutation CreateCustomer($input: CustomerInput!) {
            createCustomer(input: $input) {
                customer {
                    email
                }
            }
        }
    """
    
    variables = {
        "input": {
            "firstname": "John",
            "lastname": "Doe", 
            "email": "john.doe@example.com",
            "password": "Airflow@123"
        }
    }
    
    response = requests.post(
        graphql_url,
        json={'query': mutation, 'variables': variables},
        headers={'Content-Type': 'application/json'}
    )
    response.raise_for_status()
    data = response.json()
    
    # Extract email from response
    customer_email = data['data']['createCustomer']['customer']['email']
    return customer_email

def generate_customer_token(**context):
    """
    Generate authentication token for the created customer using GraphQL mutation.
    Returns the customer token for downstream tasks.
    """
    ti = context['ti']
    customer_email = ti.xcom_pull(task_ids='create_customer')
    
    # Get Magento connection
    conn = BaseHook.get_connection('magento_default')
    base_url = conn.host
    if not base_url.endswith('/'):
        base_url += '/'
    graphql_url = base_url + 'graphql'
    
    mutation = """
        mutation LoginCustomer($email: String!, $password: String!) {
            loginCustomer(email: $email, password: $password) {
                token
            }
        }
    """
    
    variables = {
        "email": customer_email,
        "password": "Airflow@123"
    }
    
    response = requests.post(
        graphql_url,
        json={'query': mutation, 'variables': variables},
        headers={'Content-Type': 'application/json'}
    )
    response.raise_for_status()
    data = response.json()
    
    # Extract token from response
    customer_token = data['data']['loginCustomer']['token']
    return customer_token

def get_customer_info(**context):
    """
    Retrieve customer information using authentication token via GraphQL query.
    Returns the customer information.
    """
    ti = context['ti']
    customer_token = ti.xcom_pull(task_ids='generate_customer_token')
    
    # Get Magento connection
    conn = BaseHook.get_connection('magento_default')
    base_url = conn.host
    if not base_url.endswith('/'):
        base_url += '/'
    graphql_url = base_url + 'graphql'
    
    query = """
        query GetCustomer {
            currentCustomer {
                firstname
                lastname
                email
            }
        }
    """
    
    headers = {
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {customer_token}'
    }
    
    response = requests.post(
        graphql_url,
        json={'query': query},
        headers=headers
    )
    response.raise_for_status()
    data = response.json()
    
    # Extract customer info from response
    customer_info = data['data']['currentCustomer']
    return customer_info

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 8, 22),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'sivajik34__magento-airflow__magento_customer_graphql',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 8, 22),
    tags=['magento', 'graphql', 'e-commerce']
) as dag:
    
    create_customer_task = PythonOperator(
        task_id='create_customer',
        python_callable=create_customer,
    )
    
    generate_customer_token_task = PythonOperator(
        task_id='generate_customer_token',
        python_callable=generate_customer_token,
    )
    
    get_customer_info_task = PythonOperator(
        task_id='get_customer_info',
        python_callable=get_customer_info,
    )
    
    create_customer_task >> generate_customer_token_task >> get_customer_info_task