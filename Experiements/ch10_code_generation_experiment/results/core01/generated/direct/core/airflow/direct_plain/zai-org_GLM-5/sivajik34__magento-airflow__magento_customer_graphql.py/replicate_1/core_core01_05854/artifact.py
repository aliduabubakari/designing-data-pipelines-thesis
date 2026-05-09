"""
Magento GraphQL Customer DAG
Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations
"""

from datetime import datetime, timedelta
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def create_customer(**context):
    """
    Create a new customer in Magento system using GraphQL API.
    Pushes customer_email to XCom for downstream tasks.
    """
    hook = HttpHook(http_conn_id='magento_default', method='POST')

    mutation = """
    mutation {
        createCustomer(
            input: {
                firstname: "John"
                lastname: "Doe"
                email: "john.doe@example.com"
                password: "Airflow@123"
            }
        ) {
            customer {
                email
                firstname
                lastname
            }
        }
    }
    """

    response = hook.run(
        endpoint='/graphql',
        data=json.dumps({'query': mutation}),
        headers={'Content-Type': 'application/json'}
    )

    result = response.json()
    customer_email = result.get('data', {}).get('createCustomer', {}).get('customer', {}).get('email')

    if not customer_email:
        customer_email = 'john.doe@example.com'

    context['ti'].xcom_push(key='customer_email', value=customer_email)
    return customer_email


def generate_customer_token(**context):
    """
    Generate authentication token for the created customer using GraphQL API.
    Pulls customer_email from XCom and pushes customer_token to XCom.
    """
    ti = context['ti']
    customer_email = ti.xcom_pull(task_ids='create_customer', key='customer_email')

    hook = HttpHook(http_conn_id='magento_default', method='POST')

    mutation = f"""
    mutation {{
        generateCustomerToken(
            email: "{customer_email}"
            password: "Airflow@123"
        ) {{
            token
        }}
    }}
    """

    response = hook.run(
        endpoint='/graphql',
        data=json.dumps({'query': mutation}),
        headers={'Content-Type': 'application/json'}
    )

    result = response.json()
    customer_token = result.get('data', {}).get('generateCustomerToken', {}).get('token')

    if not customer_token:
        raise ValueError("Failed to generate customer token")

    ti.xcom_push(key='customer_token', value=customer_token)
    return customer_token


def get_customer_info(**context):
    """
    Retrieve customer information using authentication token via GraphQL API.
    Pulls customer_token from XCom and pushes customer_info to XCom.
    """
    ti = context['ti']
    customer_token = ti.xcom_pull(task_ids='generate_customer_token', key='customer_token')

    hook = HttpHook(http_conn_id='magento_default', method='POST')

    query = """
    {
        customer {
            firstname
            lastname
            email
            addresses {
                firstname
                lastname
                street
                city
            }
        }
    }
    """

    response = hook.run(
        endpoint='/graphql',
        data=json.dumps({'query': query}),
        headers={
            'Content-Type': 'application/json',
            'Authorization': f'Bearer {customer_token}'
        }
    )

    result = response.json()
    customer_info = result.get('data', {}).get('customer')

    if not customer_info:
        raise ValueError("Failed to retrieve customer information")

    ti.xcom_push(key='customer_info', value=customer_info)
    return customer_info


with DAG(
    dag_id='magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['magento', 'graphql', 'e-commerce', 'customer'],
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