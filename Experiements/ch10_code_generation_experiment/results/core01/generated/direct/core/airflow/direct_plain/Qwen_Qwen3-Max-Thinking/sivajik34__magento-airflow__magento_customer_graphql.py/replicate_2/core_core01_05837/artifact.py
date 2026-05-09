from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_customer_email(**context):
    ti = context['ti']
    response = ti.xcom_pull(task_ids='create_customer')
    if isinstance(response, str):
        response = json.loads(response)
    customer_email = response.get('data', {}).get('createCustomer', {}).get('customer', {}).get('email')
    if not customer_email:
        raise ValueError("Customer email not found in create_customer response")
    return customer_email

def extract_customer_token(**context):
    ti = context['ti']
    response = ti.xcom_pull(task_ids='generate_customer_token')
    if isinstance(response, str):
        response = json.loads(response)
    customer_token = response.get('data', {}).get('generateCustomerToken', {}).get('token')
    if not customer_token:
        raise ValueError("Customer token not found in generate_customer_token response")
    return customer_token

with DAG(
    'magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['e-commerce', 'magento'],
) as dag:

    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        http_conn_id='magento_default',
        endpoint='graphql',
        method='POST',
        headers={"Content-Type": "application/json"},
        data=json.dumps({
            "query": """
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
                        }
                    }
                }
            """
        }),
        response_filter=lambda response: response.json(),
    )

    extract_email = PythonOperator(
        task_id='extract_customer_email',
        python_callable=extract_customer_email,
    )

    generate_customer_token = SimpleHttpOperator(
        task_id='generate_customer_token',
        http_conn_id='magento_default',
        endpoint='graphql',
        method='POST',
        headers={"Content-Type": "application/json"},
        data=json.dumps({
            "query": """
                mutation($email: String!, $password: String!) {
                    generateCustomerToken(email: $email, password: $password) {
                        token
                    }
                }
            """,
            "variables": {
                "email": "{{ ti.xcom_pull(task_ids='extract_customer_email') }}",
                "password": "Airflow@123"
            }
        }),
        response_filter=lambda response: response.json(),
    )

    extract_token = PythonOperator(
        task_id='extract_customer_token',
        python_callable=extract_customer_token,
    )

    get_customer_info = SimpleHttpOperator(
        task_id='get_customer_info',
        http_conn_id='magento_default',
        endpoint='graphql',
        method='POST',
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer {{ ti.xcom_pull(task_ids='extract_customer_token') }}"
        },
        data=json.dumps({
            "query": """
                {
                    customer {
                        firstname
                        lastname
                        email
                    }
                }
            """
        }),
        response_filter=lambda response: response.json(),
    )

    create_customer >> extract_email >> generate_customer_token >> extract_token >> get_customer_info