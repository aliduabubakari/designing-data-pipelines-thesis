from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.models import Variable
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
    response = context['ti'].xcom_pull(task_ids='create_customer')
    customer_email = json.loads(response)['customer']['email']
    context['ti'].xcom_push(key='customer_email', value=customer_email)

def extract_customer_token(**context):
    response = context['ti'].xcom_pull(task_ids='generate_customer_token')
    customer_token = json.loads(response)['generateCustomerToken']['token']
    context['ti'].xcom_push(key='customer_token', value=customer_token)

with DAG(
    'magento_graphql_customer',
    default_args=default_args,
    description='Creates Magento customer, generates auth token, and retrieves customer info via GraphQL',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['magento', 'graphql', 'customer'],
) as dag:

    create_customer = SimpleHttpOperator(
        task_id='create_customer',
        method='POST',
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
        response_filter=lambda response: response.text,
        log_response=True,
        http_conn_id='magento_default',
    )

    extract_email = PythonOperator(
        task_id='extract_customer_email',
        python_callable=extract_customer_email,
        provide_context=True,
    )

    generate_customer_token = SimpleHttpOperator(
        task_id='generate_customer_token',
        method='POST',
        endpoint='graphql',
        data=json.dumps({
            "query": """
                mutation {
                    generateCustomerToken(email: "{{ ti.xcom_pull(task_ids='extract_customer_email', key='customer_email') }}", password: "Airflow@123") {
                        token
                    }
                }
            """
        }),
        headers={"Content-Type": "application/json"},
        response_filter=lambda response: response.text,
        log_response=True,
        http_conn_id='magento_default',
    )

    extract_token = PythonOperator(
        task_id='extract_customer_token',
        python_callable=extract_customer_token,
        provide_context=True,
    )

    get_customer_info = SimpleHttpOperator(
        task_id='get_customer_info',
        method='POST',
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
            "Authorization": "Bearer {{ ti.xcom_pull(task_ids='extract_customer_token', key='customer_token') }}"
        },
        response_filter=lambda response: response.text,
        log_response=True,
        http_conn_id='magento_default',
    )

    create_customer >> extract_email >> generate_customer_token >> extract_token >> get_customer_info