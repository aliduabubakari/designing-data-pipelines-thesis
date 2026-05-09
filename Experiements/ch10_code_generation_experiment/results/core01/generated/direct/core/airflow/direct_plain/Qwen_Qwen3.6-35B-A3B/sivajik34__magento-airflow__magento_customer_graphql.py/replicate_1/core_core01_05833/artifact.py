import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import requests

logger = logging.getLogger(__name__)

def create_customer(**context):
    ti = context["ti"]
    conn = BaseHook.get_connection("magento_default")
    base_url = conn.host.rstrip("/")
    endpoint = f"{base_url}/graphql"
    headers = {"Content-Type": "application/json"}
    payload = {
        "query": "mutation { createCustomer(input: { firstname: \"John\", lastname: \"Doe\", email: \"john.doe@example.com\", password: \"Airflow@123\" }) { customer { email } } }"
    }
    logger.info("Creating customer in Magento...")
    response = requests.post(endpoint, json=payload, headers=headers)
    response.raise_for_status()
    data = response.json()
    customer_email = data["data"]["createCustomer"]["customer"]["email"]
    ti.xcom_push(key="customer_email", value=customer_email)
    logger.info(f"Customer created with email: {customer_email}")
    return customer_email

def generate_customer_token(**context):
    ti = context["ti"]
    email = ti.xcom_pull(task_ids="create_customer", key="customer_email")
    conn = BaseHook.get_connection("magento_default")
    base_url = conn.host.rstrip("/")
    endpoint = f"{base_url}/graphql"
    headers = {"Content-Type": "application/json"}
    payload = {
        "query": f"mutation {{ generateCustomerToken(email: \"{email}\", password: \"Airflow@123\") {{ token }} }}"
    }
    logger.info(f"Generating token for email: {email}...")
    response = requests.post(endpoint, json=payload, headers=headers)
    response.raise_for_status()
    data = response.json()
    token = data["data"]["generateCustomerToken"]["token"]
    ti.xcom_push(key="customer_token", value=token)
    logger.info("Customer token generated successfully.")
    return token

def get_customer_info(**context):
    ti = context["ti"]
    token = ti.xcom_pull(task_ids="generate_customer_token", key="customer_token")
    conn = BaseHook.get_connection("magento_default")
    base_url = conn.host.rstrip("/")
    endpoint = f"{base_url}/graphql"
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
    payload = {
        "query": "{ customer { email firstname lastname } }"
    }
    logger.info("Retrieving customer information...")
    response = requests.post(endpoint, json=payload, headers=headers)
    response.raise_for_status()
    data = response.json()
    customer_info = data["data"]["customer"]
    ti.xcom_push(key="customer_info", value=customer_info)
    logger.info(f"Customer info retrieved: {customer_info}")
    return customer_info

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 8, 22),
}

with DAG(
    dag_id="sivajik34__magento-airflow__magento_customer_graphql",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations",
    tags=["magento", "graphql", "e-commerce"],
) as dag:
    create_customer_task = PythonOperator(
        task_id="create_customer",
        python_callable=create_customer,
    )

    generate_customer_token_task = PythonOperator(
        task_id="generate_customer_token",
        python_callable=generate_customer_token,
    )

    get_customer_info_task = PythonOperator(
        task_id="get_customer_info",
        python_callable=get_customer_info,
    )

    create_customer_task >> generate_customer_token_task >> get_customer_info_task