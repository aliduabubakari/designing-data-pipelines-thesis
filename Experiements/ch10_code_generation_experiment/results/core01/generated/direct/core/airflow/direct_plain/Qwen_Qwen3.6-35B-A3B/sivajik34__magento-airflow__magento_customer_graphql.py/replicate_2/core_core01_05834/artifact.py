from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 8, 22),
    "catchup": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="magento_graphql_customer",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["e-commerce", "magento", "graphql"],
) as dag:

    def create_customer(**context):
        hook = HttpHook(method="POST", http_conn_id="magento_default")
        payload = {
            "query": 'mutation { createCustomerV2(input: { firstname: "John", lastname: "Doe", email: "john.doe@example.com", password: "Airflow@123" }) { customer { email } } }'
        }
        response = hook.run(endpoint="/graphql", json=payload, headers={"Content-Type": "application/json"})
        return response.json()

    def generate_customer_token(**context):
        ti = context["ti"]
        prev_response = ti.xcom_pull(task_ids="create_customer", key="return_value")
        email = prev_response.get("customer", {}).get("email", "john.doe@example.com") if isinstance(prev_response, dict) else "john.doe@example.com"
        hook = HttpHook(method="POST", http_conn_id="magento_default")
        payload = {
            "query": f'mutation {{ generateCustomerToken(email: "{email}", password: "Airflow@123") {{ token }} }}'
        }
        response = hook.run(endpoint="/graphql", json=payload, headers={"Content-Type": "application/json"})
        return response.json()

    def get_customer_info(**context):
        ti = context["ti"]
        prev_response = ti.xcom_pull(task_ids="generate_customer_token", key="return_value")
        token = prev_response.get("generateCustomerToken", {}).get("token", "") if isinstance(prev_response, dict) else ""
        email = "john.doe@example.com"
        hook = HttpHook(method="POST", http_conn_id="magento_default")
        payload = {
            "query": f'query {{ customer(email: "{email}", authToken: "{token}") {{ firstname lastname email }} }}'
        }
        response = hook.run(endpoint="/graphql", json=payload, headers={"Content-Type": "application/json"})
        return response.json()

    create_customer_task = PythonOperator(
        task_id="create_customer",
        python_callable=create_customer,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    generate_token_task = PythonOperator(
        task_id="generate_customer_token",
        python_callable=generate_customer_token,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    get_info_task = PythonOperator(
        task_id="get_customer_info",
        python_callable=get_customer_info,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    create_customer_task >> generate_token_task >> get_info_task