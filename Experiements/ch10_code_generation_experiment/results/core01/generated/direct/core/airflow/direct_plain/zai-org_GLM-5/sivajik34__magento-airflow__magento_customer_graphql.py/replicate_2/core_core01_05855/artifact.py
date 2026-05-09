from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook

import json

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def create_customer(**context):
    """Create a new customer in Magento system using GraphQL mutation."""
    hook = HttpHook(method='POST', http_conn_id='magento_default')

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

    payload = {
        "query": mutation,
        "variables": variables
    }

    response = hook.run(
        endpoint='/graphql',
        data=json.dumps(payload),
        headers={'Content-Type': 'application/json'}
    )

    result = response.json()

    if 'errors' in result:
        raise Exception(f"GraphQL Error: {result['errors']}")

    customer_email = result['data']['createCustomer']['customer']['email']

    context['ti'].xcom_push(key='customer_email', value=customer_email)
    return customer_email


def generate_customer_token(**context):
    """Generate authentication token for the created customer."""
    customer_email = context['ti'].xcom_pull(
        task_ids='create_customer',
        key='customer_email'
    )

    if not customer_email:
        raise ValueError("customer_email not found from previous task")

    hook = HttpHook(method='POST', http_conn_id='magento_default')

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

    payload = {
        "query": mutation,
        "variables": variables
    }

    response = hook.run(
        endpoint='/graphql',
        data=json.dumps(payload),
        headers={'Content-Type': 'application/json'}
    )

    result = response.json()

    if 'errors' in result:
        raise Exception(f"GraphQL Error: {result['errors']}")

    customer_token = result['data']['generateCustomerToken']['token']

    context['ti'].xcom_push(key='customer_token', value=customer_token)
    return customer_token


def get_customer_info(**context):
    """Retrieve customer information using authentication token."""
    customer_token = context['ti'].xcom_pull(
        task_ids='generate_customer_token',
        key='customer_token'
    )

    if not customer_token:
        raise ValueError("customer_token not found from previous task")

    hook = HttpHook(method='POST', http_conn_id='magento_default')

    query = """
    query getCustomer {
        customer {
            email
            firstname
            lastname
        }
    }
    """

    payload = {
        "query": query
    }

    response = hook.run(
        endpoint='/graphql',
        data=json.dumps(payload),
        headers={
            'Content-Type': 'application/json',
            'Authorization': f'Bearer {customer_token}'
        }
    )

    result = response.json()

    if 'errors' in result:
        raise Exception(f"GraphQL Error: {result['errors']}")

    customer_info = result['data']['customer']

    context['ti'].xcom_push(key='customer_info', value=customer_info)
    return customer_info


with DAG(
    dag_id='magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, '
                'and retrieves customer information using GraphQL operations',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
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