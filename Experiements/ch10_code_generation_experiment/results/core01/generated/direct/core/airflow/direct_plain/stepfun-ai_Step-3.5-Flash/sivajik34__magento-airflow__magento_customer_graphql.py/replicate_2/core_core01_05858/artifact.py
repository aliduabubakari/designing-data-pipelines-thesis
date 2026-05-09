from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.hooks.base import BaseHook
import requests
from datetime import datetime, timedelta

default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def get_graphql_endpoint():
    """Get Magento GraphQL endpoint from connection"""
    conn = BaseHook.get_connection('magento_default')
    base_url = conn.get_uri()
    return base_url.rstrip('/') + '/graphql'

def create_customer():
    """Create a new customer in Magento via GraphQL"""
    endpoint = get_graphql_endpoint()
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
    response = requests.post(
        url=endpoint,
        data=mutation,
        headers={'Content-Type': 'application/graphql'}
    )
    response.raise_for_status()
    data = response.json()
    email = data['data']['createCustomer']['customer']['email']
    return email

def generate_customer_token(**context):
    """Generate authentication token for customer via GraphQL"""
    ti = context['ti']
    email = ti.xcom_pull(task_ids='create_customer')
    endpoint = get_graphql_endpoint()
    mutation = """
    mutation {
        generateCustomerToken(email: "%s", password: "Airflow@123") {
            token
        }
    }
    """ % email
    response = requests.post(
        url=endpoint,
        data=mutation,
        headers={'Content-Type': 'application/graphql'}
    )
    response.raise_for_status()
    data = response.json()
    token = data['data']['generateCustomerToken']['token']
    return token

def get_customer_info(**context):
    """Retrieve customer information using authentication token"""
    ti = context['ti']
    token = ti.xcom_pull(task_ids='generate_customer_token')
    endpoint = get_graphql_endpoint()
    query = """
    query {
        customer {
            firstname
            lastname
            email
        }
    }
    """
    response = requests.post(
        url=endpoint,
        data=query,
        headers={
            'Content-Type': 'application/graphql',
            'Authorization': f'Bearer {token}'
        }
    )
    response.raise_for_status()
    data = response.json()
    customer_info = data['data']['customer']
    return customer_info

with DAG(
    dag_id='sivajik34__magento-airflow__magento_customer_graphql',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    default_args=default_args,
    tags=['magento', 'graphql', 'customer', 'e-commerce']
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