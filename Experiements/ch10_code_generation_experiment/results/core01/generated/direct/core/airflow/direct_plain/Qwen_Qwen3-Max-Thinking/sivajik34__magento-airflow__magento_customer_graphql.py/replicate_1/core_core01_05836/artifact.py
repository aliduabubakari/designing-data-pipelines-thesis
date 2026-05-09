from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
from airflow.models import Variable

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
    # Assuming the response is a JSON dict containing 'email'
    # Adjust based on actual Magento response structure
    if isinstance(response, dict):
        email = response.get('email') or response.get('customer_email')
    else:
        # Fallback: use hardcoded email if response parsing fails
        email = 'john.doe@example.com'
    ti.xcom_push(key='customer_email', value=email)

def extract_customer_token(**context):
    ti = context['ti']
    response = ti.xcom_pull(task_ids='generate_customer_token')
    # Assuming the response is a string token or dict with 'token'
    if isinstance(response, dict):
        token = response.get('token')
    else:
        token = response  # Assume raw token string
    ti.xcom_push(key='customer_token', value=str(token))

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
        endpoint='/graphql',
        method='POST',
        data='''
        {
          "query": "mutation { createCustomer(input: { firstname: \\"John\\", lastname: \\"Doe\\", email: \\"john.doe@example.com\\", password: \\"Airflow@123\\" }) { customer { email } } }"
        }
        ''',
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
        endpoint='/graphql',
        method='POST',
        data='''
        {
          "query": "mutation { generateCustomerToken(email: \\"{{ task_instance.xcom_pull(task_ids='extract_customer_email', key='customer_email') }}\\", password: \\"Airflow@123\\") { token } }"
        }
        ''',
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
        endpoint='/graphql',
        method='POST',
        data='''
        {
          "query": "query { customer { firstname lastname email } }"
        }
        ''',
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer {{ task_instance.xcom_pull(task_ids='extract_customer_token', key='customer_token') }}"
        },
        response_filter=lambda response: response.json(),
    )

    create_customer >> extract_email >> generate_customer_token >> extract_token >> get_customer_info