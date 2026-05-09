import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from airflow.exceptions import AirflowException
import requests

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def create_customer_request():
    """
    Create a new customer in Magento system via GraphQL API.
    Returns customer email for downstream tasks.
    """
    magento_url = Variable.get("magento_default", default_var="http://localhost/graphql")
    
    # GraphQL mutation for customer creation
    mutation = """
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
    
    headers = {
        'Content-Type': 'application/json',
    }
    
    payload = {
        'query': mutation
    }
    
    try:
        response = requests.post(magento_url, json=payload, headers=headers)
        response.raise_for_status()
        result = response.json()
        
        if 'errors' in result:
            raise AirflowException(f"GraphQL error: {result['errors']}")
        
        customer_email = result.get('data', {}).get('createCustomer', {}).get('customer', {}).get('email')
        if not customer_email:
            raise AirflowException("Customer email not found in response")
        
        return customer_email
        
    except requests.exceptions.RequestException as e:
        raise AirflowException(f"HTTP request failed: {str(e)}")

def generate_customer_token_request(**context):
    """
    Generate authentication token for the created customer.
    Uses customer email from previous task.
    """
    customer_email = context['ti'].xcom_pull(task_ids='create_customer')
    if not customer_email:
        raise AirflowException("Customer email not available from previous task")
    
    magento_url = Variable.get("magento_default", default_var="http://localhost/graphql")
    
    # GraphQL mutation for token generation
    mutation = """
    mutation {
        generateCustomerToken(
            email: "%s",
            password: "Airflow@123"
        ) {
            token
        }
    }
    """ % customer_email
    
    headers = {
        'Content-Type': 'application/json',
    }
    
    payload = {
        'query': mutation
    }
    
    try:
        response = requests.post(magento_url, json=payload, headers=headers)
        response.raise_for_status()
        result = response.json()
        
        if 'errors' in result:
            raise AirflowException(f"GraphQL error: {result['errors']}")
        
        customer_token = result.get('data', {}).get('generateCustomerToken', {}).get('token')
        if not customer_token:
            raise AirflowException("Customer token not found in response")
        
        return customer_token
        
    except requests.exceptions.RequestException as e:
        raise AirflowException(f"HTTP request failed: {str(e)}")

def get_customer_info_request(**context):
    """
    Retrieve customer information using authentication token.
    Uses customer token from previous task.
    """
    customer_token = context['ti'].xcom_pull(task_ids='generate_customer_token')
    if not customer_token:
        raise AirflowException("Customer token not available from previous task")
    
    magento_url = Variable.get("magento_default", default_var="http://localhost/graphql")
    
    # GraphQL query for customer information
    query = """
    query {
        customer {
            firstname
            lastname
            email
            created_at
        }
    }
    """
    
    headers = {
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {customer_token}'
    }
    
    payload = {
        'query': query
    }
    
    try:
        response = requests.post(magento_url, json=payload, headers=headers)
        response.raise_for_status()
        result = response.json()
        
        if 'errors' in result:
            raise AirflowException(f"GraphQL error: {result['errors']}")
        
        customer_info = result.get('data', {}).get('customer')
        if not customer_info:
            raise AirflowException("Customer information not found in response")
        
        return customer_info
        
    except requests.exceptions.RequestException as e:
        raise AirflowException(f"HTTP request failed: {str(e)}")

with DAG(
    dag_id='magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['magento', 'graphql', 'customer', 'e-commerce'],
) as dag:
    
    # Task 1: Create customer
    create_customer = PythonOperator(
        task_id='create_customer',
        python_callable=create_customer_request,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 2: Generate customer token
    generate_customer_token = PythonOperator(
        task_id='generate_customer_token',
        python_callable=generate_customer_token_request,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 3: Get customer information
    get_customer_info = PythonOperator(
        task_id='get_customer_info',
        python_callable=get_customer_info_request,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Set up dependencies
    create_customer >> generate_customer_token >> get_customer_info