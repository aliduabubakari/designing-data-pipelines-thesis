"""
Magento Customer GraphQL DAG

This DAG creates a Magento customer, generates authentication token,
and retrieves customer information using GraphQL operations.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook
import json


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 8, 22),
}


def create_customer(**context):
    """
    Create a new customer in Magento system using GraphQL API.
    
    Returns:
        str: The email of the created customer
    """
    mutation = """
    mutation createCustomer($input: CustomerInput!) {
        createCustomer(input: $input) {
            customer {
                email
                firstname
                lastname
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
    
    http_hook = HttpHook(http_conn_id='magento_default', method='POST')
    response = http_hook.run(
        endpoint='/graphql',
        data=json.dumps({'query': mutation, 'variables': variables}),
        headers={'Content-Type': 'application/json'},
    )
    
    result = response.json()
    
    if 'errors' in result:
        raise Exception(f"GraphQL errors: {result['errors']}")
    
    customer_email = result['data']['createCustomer']['customer']['email']
    
    context['ti'].xcom_push(key='customer_email', value=customer_email)
    return customer_email


def generate_customer_token(**context):
    """
    Generate authentication token for the created customer.
    
    Returns:
        str: The customer authentication token
    """
    ti = context['ti']
    customer_email = ti.xcom_pull(task_ids='create_customer', key='customer_email')
    
    if not customer_email:
        customer_email = "john.doe@example.com"
    
    mutation = """
    mutation generateCustomerToken($email: String!, $password: String!) {
        generateCustomerToken(email: $email, password: $password) {
            token
        }
    }
    """
    
    variables = {
        "email": customer_email,
        "password": "Airflow@123"
    }
    
    http_hook = HttpHook(http_conn_id='magento_default', method='POST')
    response = http_hook.run(
        endpoint='/graphql',
        data=json.dumps({'query': mutation, 'variables': variables}),
        headers={'Content-Type': 'application/json'},
    )
    
    result = response.json()
    
    if 'errors' in result:
        raise Exception(f"GraphQL errors: {result['errors']}")
    
    customer_token = result['data']['generateCustomerToken']['token']
    
    ti.xcom_push(key='customer_token', value=customer_token)
    return customer_token


def get_customer_info(**context):
    """
    Retrieve customer information using authentication token.
    
    Returns:
        dict: Customer information dictionary
    """
    ti = context['ti']
    customer_token = ti.xcom_pull(task_ids='generate_customer_token', key='customer_token')
    
    if not customer_token:
        raise ValueError("Customer token not found in XCom")
    
    query = """
    query {
        customer {
            firstname
            lastname
            email
        }
    }
    """
    
    http_hook = HttpHook(http_conn_id='magento_default', method='POST')
    response = http_hook.run(
        endpoint='/graphql',
        data=json.dumps({'query': query}),
        headers={
            'Content-Type': 'application/json',
            'Authorization': f'Bearer {customer_token}'
        },
    )
    
    result = response.json()
    
    if 'errors' in result:
        raise Exception(f"GraphQL errors: {result['errors']}")
    
    customer_info = result['data']['customer']
    
    ti.xcom_push(key='customer_info', value=customer_info)
    return customer_info


with DAG(
    'magento_graphql_customer',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['magento', 'graphql', 'customer', 'e-commerce'],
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