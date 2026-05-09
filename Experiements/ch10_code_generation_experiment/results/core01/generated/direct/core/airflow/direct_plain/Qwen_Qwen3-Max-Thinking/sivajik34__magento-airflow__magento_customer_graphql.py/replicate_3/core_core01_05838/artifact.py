from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
import json


def extract_customer_email(**context):
    """Extract customer email from create_customer response."""
    ti = context['ti']
    response = ti.xcom_pull(task_ids='create_customer')
    # Assuming Magento returns JSON with customer email in a known path
    # Adjust based on actual Magento API response structure
    if isinstance(response, str):
        response = json.loads(response)
    email = response.get('data', {}).get('createCustomer', {}).get('customer', {}).get('email')
    if not email:
        # Fallback to hardcoded if not in response (as per step params)
        email = 'john.doe@example.com'
    ti.xcom_push(key='customer_email', value=email)


def extract_customer_token(**context):
    """Extract customer token from generate_customer_token response."""
    ti = context['ti']
    response = ti.xcom_pull(task_ids='generate_customer_token')
    if isinstance(response, str):
        response = json.loads(response)
    token = response.get('data', {}).get('generateCustomerToken', {}).get('token')
    if not token:
        # Fallback: some Magento versions return token at root
        token = response.get('token')
    ti.xcom_push(key='customer_token', value=token)


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['magento', 'ecommerce'],
) as dag:

    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        http_conn_id='magento_default',
        endpoint='graphql',
        method='POST',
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
        headers={"Content-Type": "application/json"},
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
        data=json.dumps({
            "query": """
                mutation {
                    generateCustomerToken(
                        email: "{{ task_instance.xcom_pull(task_ids='extract_customer_email', key='customer_email') }}",
                        password: "Airflow@123"
                    ) {
                        token
                    }
                }
            """
        }),
        headers={"Content-Type": "application/json"},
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
        data=json.dumps({
            "query": """
                query {
                    customer {
                        firstname
                        lastname
                        email
                    }
                }
            """
        }),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer {{ task_instance.xcom_pull(task_ids='extract_customer_token', key='customer_token') }}"
        },
        response_filter=lambda response: response.json(),
    )

    create_customer >> extract_email >> generate_customer_token >> extract_token >> get_customer_info