from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 8, 22),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_customer_email(**context):
    response = context['ti'].xcom_pull(task_ids='create_customer')
    customer_email = json.loads(response)['customer']['email']
    return customer_email

def extract_customer_token(**context):
    response = context['ti'].xcom_pull(task_ids='generate_customer_token')
    customer_token = json.loads(response)['generateCustomerToken']['token']
    return customer_token

with DAG(
    'magento_graphql_customer',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['magento', 'graphql', 'customer']
) as dag:

    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data=json.dumps({
            "query": """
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
        }),
        headers={"Content-Type": "application/json"},
        response_filter=lambda response: json.loads(response.text),
        log_response=True
    )

    generate_customer_token = SimpleHttpOperator(
        task_id='generate_customer_token',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
        data=json.dumps({
            "query": """
                mutation {
                    generateCustomerToken(
                        email: "{{ ti.xcom_pull(task_ids='create_customer') | from_json | get('customer', {}) | get('email') }}",
                        password: "Airflow@123"
                    ) {
                        token
                    }
                }
            """
        }),
        headers={"Content-Type": "application/json"},
        response_filter=lambda response: json.loads(response.text),
        log_response=True
    )

    get_customer_info = SimpleHttpOperator(
        task_id='get_customer_info',
        method='POST',
        http_conn_id='magento_default',
        endpoint='graphql',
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
            "Authorization": "Bearer {{ ti.xcom_pull(task_ids='generate_customer_token') | from_json | get('generateCustomerToken', {}) | get('token') }}"
        },
        response_filter=lambda response: json.loads(response.text),
        log_response=True
    )

    create_customer >> generate_customer_token >> get_customer_info