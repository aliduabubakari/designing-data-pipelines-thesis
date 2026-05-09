from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import requests

def _get_magento_base_url():
    try:
        conn = BaseHook.get_connection('magento_default')
        schema = conn.schema or 'http'
        return f"{schema}://{conn.host}"
    except Exception:
        return "http://magento.local"

def create_customer(**kwargs):
    base_url = _get_magento_base_url()
    query = """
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
    response = requests.post(f"{base_url}/graphql", json={"query": query})
    response.raise_for_status()
    data = response.json()
    email = data.get("data", {}).get("createCustomer", {}).get("customer", {}).get("email", "john.doe@example.com")
    kwargs['ti'].xcom_push(key='customer_email', value=email)
    return email

def generate_customer_token(**kwargs):
    ti = kwargs['ti']
    email = ti.xcom_pull(task_ids='create_customer', key='customer_email') or "john.doe@example.com"
    base_url = _get_magento_base_url()
    query = f"""
    mutation {{
        generateCustomerToken(input: {{
            email: "{email}",
            password: "Airflow@123"
        }}) {{
            token
        }}
    }}
    """
    response = requests.post(f"{base_url}/graphql", json={"query": query})
    response.raise_for_status()
    data = response.json()
    token = data.get("data", {}).get("generateCustomerToken", {}).get("token", "")
    ti.xcom_push(key='customer_token', value=token)
    return token

def get_customer_info(**kwargs):
    ti = kwargs['ti']
    token = ti.xcom_pull(task_ids='generate_customer_token', key='customer_token')
    base_url = _get_magento_base_url()
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    query = """
    query {
        customer {
            email
            firstname
            lastname
        }
    }
    """
    response = requests.post(f"{base_url}/graphql", json={"query": query}, headers=headers)
    response.raise_for_status()
    data = response.json()
    info = data.get("data", {}).get("customer", {})
    ti.xcom_push(key='customer_info', value=info)
    return info

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 8, 22),
}

with DAG(
    dag_id="magento_graphql_customer",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["e-commerce", "magento", "graphql"],
) as dag:

    t_create = PythonOperator(
        task_id="create_customer",
        python_callable=create_customer,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    t_token = PythonOperator(
        task_id="generate_customer_token",
        python_callable=generate_customer_token,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    t_info = PythonOperator(
        task_id="get_customer_info",
        python_callable=get_customer_info,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    t_create >> t_token >> t_info