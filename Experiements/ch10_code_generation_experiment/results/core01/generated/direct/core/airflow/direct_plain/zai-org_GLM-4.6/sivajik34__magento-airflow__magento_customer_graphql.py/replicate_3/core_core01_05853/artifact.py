from __future__ import annotations

import json
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.http import HttpOperator
from airflow.providers.http.operators.http import SimpleHttpOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 8, 22),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="sivajik34__magento-airflow__magento_customer_graphql",
    dag_display_name="magento_graphql_customer",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["e-commerce", "magento", "graphql"],
    description="Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations",
) as dag:
    
    create_customer = SimpleHttpOperator(
        task_id="create_customer",
        http_conn_id="magento_default",
        endpoint="/graphql",
        method="POST",
        headers={"Content-Type": "application/json"},
        data=json.dumps({
            "query": """
                mutation {
                    createCustomerV2(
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
        log_response=True,
        response_filter=lambda response: json.loads(response.text),
        do_xcom_push=True,
    )

    generate_customer_token = SimpleHttpOperator(
        task_id="generate_customer_token",
        http_conn_id="magento_default",
        endpoint="/graphql",
        method="POST",
        headers={"Content-Type": "application/json"},
        data=json.dumps({
            "query": """
                mutation generateCustomerToken($email: String!, $password: String!) {
                    generateCustomerToken(email: $email, password: $password) {
                        token
                    }
                }
            """,
            "variables": {
                "email": "john.doe@example.com",
                "password": "Airflow@123"
            }
        }),
        log_response=True,
        response_filter=lambda response: json.loads(response.text),
        do_xcom_push=True,
    )

    get_customer_info = SimpleHttpOperator(
        task_id="get_customer_info",
        http_conn_id="magento_default",
        endpoint="/graphql",
        method="POST",
        headers={"Content-Type": "application/json"},
        data=json.dumps({
            "query": """
                query getCustomerInfo {
                    customer {
                        id
                        firstname
                        lastname
                        email
                        created_at
                    }
                }
            """
        }),
        log_response=True,
        response_filter=lambda response: json.loads(response.text),
        do_xcom_push=True,
    )

    create_customer >> generate_customer_token >> get_customer_info