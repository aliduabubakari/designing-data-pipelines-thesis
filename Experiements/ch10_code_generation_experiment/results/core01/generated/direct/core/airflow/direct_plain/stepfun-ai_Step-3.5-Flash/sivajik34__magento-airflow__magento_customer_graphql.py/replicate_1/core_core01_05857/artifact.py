import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator

default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'sivajik34__magento-airflow__magento_customer_graphql',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    default_args=default_args,
    tags=['magento', 'graphql', 'e-commerce']
)

def extract_customer_email(**context):
    response = context['ti'].xcom_pull(task_ids='create_customer')
    response_data = response.json()
    email = response_data['data']['createCustomer']['customer']['email']
    return email

def extract_customer_token(**context):
    response = context['ti'].xcom_pull(task_ids='generate_customer_token')
    response_data = response.json()
    token = response_data['data']['generateCustomerToken']['token']
    return token

def extract_customer_info(**context):
    response = context['ti'].xcom_pull(task_ids='get_customer_info')
    response_data = response.json()
    customer_info = response_data['data']['customer']
    return customer_info

create_customer = SimpleHttpOperator(
    task_id='create_customer',
    http_conn_id='magento_default',
    endpoint='/graphql',
    method='POST',
    headers={'Content-Type': 'application/json'},
    data=json.dumps({
        "query": "mutation createCustomer($input: CustomerInput!) { createCustomer(input: $input) { customer { email } } }",
        "variables": {
            "input": {
                "firstname": "John",
                "lastname": "Doe",
                "email": "john.doe@example.com",
                "password": "Airflow@123"
            }
        }
    }),
    dag=dag,
)

extract_customer_email_task = PythonOperator(
    task_id='extract_customer_email',
    python_callable=extract_customer_email,
    retries=0,
    dag=dag,
)

generate_customer_token = SimpleHttpOperator(
    task_id='generate_customer_token',
    http_conn_id='magento_default',
    endpoint='/graphql',
    method='POST',
    headers={'Content-Type': 'application/json'},
    data=json.dumps({
        "query": "mutation generateCustomerToken($email: String!, $password: String!) { generateCustomerToken(email: $email, password: $password) { token } }",
        "variables": {
            "email": "{{ ti.xcom_pull(task_ids='extract_customer_email') }}",
            "password": "Airflow@123"
        }
    }),
    dag=dag,
)

extract_customer_token_task = PythonOperator(
    task_id='extract_customer_token',
    python_callable=extract_customer_token,
    retries=0,
    dag=dag,
)

get_customer_info = SimpleHttpOperator(
    task_id='get_customer_info',
    http_conn_id='magento_default',
    endpoint='/graphql',
    method='POST',
    headers={
        'Content-Type': 'application/json',
        'Authorization': 'Bearer {{ ti.xcom_pull(task_ids="extract_customer_token") }}'
    },
    data=json.dumps({
        "query": "query { customer { id firstname lastname email created_at updated_at } }"
    }),
    dag=dag,
)

extract_customer_info_task = PythonOperator(
    task_id='extract_customer_info',
    python_callable=extract_customer_info,
    retries=0,
    dag=dag,
)

create_customer >> extract_customer_email_task >> generate_customer_token >> extract_customer_token_task >> get_customer_info >> extract_customer_info_task