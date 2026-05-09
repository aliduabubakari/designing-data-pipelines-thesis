from __future__ import annotations

import json
from datetime import datetime, timedelta

import requests
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 8, 22),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def create_customer(**context):
    """Create a new customer in Magento system using GraphQL API."""
    magento_url = "http://magento_default/graphql"
    
    mutation = """
    mutation {
        createCustomer(
            input: {
                firstname: "John"
                lastname: "Doe"
                email: "john.doe@example.com"
                password: "Airflow@123"
                is_subscribed: false
            }
        ) {
            customer {
                email
                firstname
                lastname
            }
        }
    }
    """
    
    headers = {"Content-Type": "application/json"}
    payload = {"query": mutation}
    
    response = requests.post(magento_url, json=payload, headers=headers)
    response.raise_for_status()
    
    result = response.json()
    customer_email = result["data"]["createCustomer"]["customer"]["email"]
    
    # Push customer email to XCom for next task
    context["task_instance"].xcom_push(key="customer_email", value=customer_email)
    
    return {"customer_email": customer_email}


def generate_customer_token(**context):
    """Generate authentication token for the created customer."""
    magento_url = "http://magento_default/graphql"
    
    # Get customer email from previous task
    customer_email = context["task_instance"].xcom_pull(
        task_ids="create_customer", key="customer_email"
    )
    
    mutation = f"""
    mutation {{
        generateCustomerToken(
            email: "{customer_email}"
            password: "Airflow@123"
        ) {{
            token
        }}
    }}
    """
    
    headers = {"Content-Type": "application/json"}
    payload = {"query": mutation}
    
    response = requests.post(magento_url, json=payload, headers=headers)
    response.raise_for_status()
    
    result = response.json()
    customer_token = result["data"]["generateCustomerToken"]["token"]
    
    # Push customer token to XCom for next task
    context["task_instance"].xcom_push(key="customer_token", value=customer_token)
    
    return {"customer_token": customer_token}


def get_customer_info(**context):
    """Retrieve customer information using authentication token."""
    magento_url = "http://magento_default/graphql"
    
    # Get customer token from previous task
    customer_token = context["task_instance"].xcom_pull(
        task_ids="generate_customer_token", key="customer_token"
    )
    
    query = """
    query {
        customer {
            id
            email
            firstname
            lastname
            is_subscribed
            addresses {
                id
                firstname
                lastname
                street
                city
                postcode
                telephone
                country {
                    code
                    label
                }
            }
        }
    }
    """
    
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {customer_token}",
    }
    payload = {"query": query}
    
    response = requests.post(magento_url, json=payload, headers=headers)
    response.raise_for_status()
    
    result = response.json()
    customer_info = result["data"]["customer"]
    
    return {"customer_info": customer_info}


with DAG(
    dag_id="sivajik34__magento-airflow__magento_customer_graphql",
    dag_display_name="magento_graphql_customer",
    doc_md="""
    ### Magento GraphQL Customer Pipeline
    
    Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations.
    
    **Steps:**
    1. Create a new customer
    2. Generate authentication token
    3. Retrieve customer information
    """,
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["magento", "graphql", "customer", "e-commerce"],
) as dag:
    
    create_customer_task = PythonOperator(
        task_id="create_customer",
        python_callable=create_customer,
        doc_md="""
        Create a new customer in Magento system.
        
        **Parameters:**
        - firstname: John
        - lastname: Doe
        - email: john.doe@example.com
        - password: Airflow@123
        """,
    )
    
    generate_customer_token_task = PythonOperator(
        task_id="generate_customer_token",
        python_callable=generate_customer_token,
        doc_md="""
        Generate authentication token for the created customer.
        
        **Inputs:**
        - customer_email (from create_customer task)
        - password: Airflow@123
        """,
    )
    
    get_customer_info_task = PythonOperator(
        task_id="get_customer_info",
        python_callable=get_customer_info,
        doc_md="""
        Retrieve customer information using authentication token.
        
        **Inputs:**
        - customer_token (from generate_customer_token task)
        """,
    )
    
    # Define task dependencies
    create_customer_task >> generate_customer_token_task >> get_customer_info_task