from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.utils.dates import days_ago
from airflow.models import Variable
import json

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def create_customer_func(**kwargs):
    hook = HttpHook(method='POST', http_conn_id='magento_default')
    data = {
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
    }
    response = hook.run(endpoint='/graphql', data=json.dumps(data), headers={"Content-Type": "application/json"})
    response.raise_for_status()
    result = response.json()
    customer_email = result['data']['createCustomer']['customer']['email']
    kwargs['ti'].xcom_push(key='customer_email', value=customer_email)

def generate_customer_token_func(**kwargs):
    ti = kwargs['ti']
    customer_email = ti.xcom_pull(task_ids='create_customer', key='customer_email')
    hook = HttpHook(method='POST', http_conn_id='magento_default')
    data = {
        "query": """
        mutation {
            generateCustomerToken(email: "%s", password: "Airflow@123") {
                token
            }
        }
        """ % customer_email
    }
    response = hook.run(endpoint='/graphql', data=json.dumps(data), headers={"Content-Type": "application/json"})
    response.raise_for_status()
    result = response.json()
    customer_token = result['data']['generateCustomerToken']['token']
    kwargs['ti'].xcom_push(key='customer_token', value=customer_token)

def get_customer_info_func(**kwargs):
    ti = kwargs['ti']
    customer_token = ti.xcom_pull(task_ids='generate_customer_token', key='customer_token')
    hook = HttpHook(method='POST', http_conn_id='magento_default')
    headers = {
        "Content-Type": "application/json",
        "Authorization": "Bearer %s" % customer_token
    }
    data = {
        "query": """
        query {
            customer {
                firstname
                lastname
                email
            }
        }
        """
    }
    response = hook.run(endpoint='/graphql', data=json.dumps(data), headers=headers)
    response.raise_for_status()
    result = response.json()
    customer_info = result['data']['customer']
    kwargs['ti'].xcom_push(key='customer_info', value=json.dumps(customer_info))

with DAG(
    'magento_graphql_customer',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['e-commerce', 'magento'],
) as dag:

    create_customer = PythonOperator(
        task_id='create_customer',
        python_callable=create_customer_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    generate_customer_token = PythonOperator(
        task_id='generate_customer_token',
        python_callable=generate_customer_token_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    get_customer_info = PythonOperator(
        task_id='get_customer_info',
        python_callable=get_customer_info_func,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    create_customer >> generate_customer_token >> get_customer_info