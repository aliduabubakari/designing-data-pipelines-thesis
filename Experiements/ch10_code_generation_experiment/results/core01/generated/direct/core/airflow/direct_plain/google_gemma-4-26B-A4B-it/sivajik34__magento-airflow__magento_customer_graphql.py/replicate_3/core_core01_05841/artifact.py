from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_email_from_response(response):
    """Extracts customer email from the create_customer response."""
    try:
        data = response.json()
        # Assuming the response structure contains the email in a predictable path
        # Adjust the key path based on actual Magento API response structure
        return data.get('customer_email') or data['data']['customer']['email']
    except (KeyError, IndexError, ValueError) as e:
        raise AirflowException(f"Failed to parse email from response: {e}")

def extract_token_from_response(response):
    """Extracts token from the generate_customer_token response."""
    try:
        data = response.json()
        # Assuming the response structure contains the token
        return data.get('customer_token') or data['data']['token']
    except (KeyError, IndexError, ValueError) as e:
        raise AirflowException(f"Failed to parse token from response: {e}")

def extract_info_from_response(response):
    """Extracts customer info from the get_customer_info response."""
    try:
        return response.json()
    except ValueError as e:
        raise AirflowException(f"Failed to parse customer info: {e}")

with DAG(
    dag_id='sivajik34__magento-airflow__magento_customer_graphql',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['e-commerce', 'magento', 'graphql'],
) as dag:

    # 1. create_customer
    # Mechanism: http_request
    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        http_conn_id='magento_default',
        endpoint='graphql',
        method='POST',
        data='{"query": "mutation { createCustomer(input: {firstname: \\\"John\\\", lastname: \\\"Doe\\\", email: \\\"john.doe@example.com\\\", password: \\\"Airflow@123\\\"}) { email } }" }',
        headers={"Content-Type": "application/json"},
        response_filter=extract_email_from_response,
    )

    # 2. generate_customer_token
    # Mechanism: http_request
    # Uses email from create_customer
    def generate_token_callable(ti):
        email = ti.xcom_pull(task_ids='create_customer')
        # In a real scenario, we use the HttpHook or a custom Python function to perform the request
        # to allow dynamic injection of the email retrieved from XCom
        from airflow.providers.http.hooks.http import HttpHook
        
        hook = HttpHook(method='POST', http_conn_id='magento_default')
        payload = {
            "query": f"mutation {{ generateToken(email: \\\"{email}\\\", password: \\\"Airflow@123\\\") {{ token }} }}"
        }
        response = hook.run(endpoint='graphql', data=str(payload).replace("'", '"'), headers={"Content-Type": "application/json"})
        return extract_token_from_response(response)

    generate_customer_token = PythonOperator(
        task_id='generate_customer_token',
        python_callable=generate_token_callable,
    )

    # 3. get_customer_info
    # Mechanism: http_request
    # Uses token from generate_customer_token
    def get_customer_info_callable(ti):
        token = ti.xcom_pull(task_ids='generate_customer_token')
        from airflow.providers.http.hooks.http import HttpHook
        
        hook = HttpHook(method='POST', http_conn_id='magento_default')
        payload = {
            "query": "query { customer { email firstName lastName } }",
            "variables": {"token": token}
        }
        # Note: Magento GraphQL usually expects the token in the Authorization header
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}"
        }
        response = hook.run(endpoint='graphql', data=str(payload).replace("'", '"'), headers=headers)
        return extract_info_from_response(response)

    get_customer_info = PythonOperator(
        task_id='get_customer_info',
        python_callable=get_customer_info_callable,
    )

    # Dependencies
    create_customer >> generate_customer_token >> get_customer_info