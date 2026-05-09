from __future__ import annotations

import json
from datetime import datetime, timedelta

import requests
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 8, 22),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

def create_customer(**context):
    """Create a new customer in Magento system"""
    url = "http://magento_default/graphql"
    headers = {"Content-Type": "application/json"}
    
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
    
    payload = {"query": mutation}
    
    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        data = response.json()
        
        if "errors" in data:
            raise Exception(f"GraphQL Error: {data['errors']}")
        
        customer_email = data["data"]["createCustomer"]["customer"]["email"]
        
        # Push customer email to XCom for next task
        task_instance = context["task_instance"]
        task_instance.xcom_push(key="customer_email", value=customer_email)
        
        return {"customer_email": customer_email}
        
    except requests.exceptions.RequestException as e:
        raise Exception(f"Failed to create customer: {str(e)}")

def generate_customer_token(**context):
    """Generate authentication token for the created customer"""
    task_instance = context["task_instance"]
    customer_email = task_instance.xcom_pull(task_ids="create_customer", key="customer_email")
    
    if not customer_email:
        raise Exception("No customer email found from previous task")
    
    url = "http://magento_default/graphql"
    headers = {"Content-Type": "application/json"}
    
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
    
    payload = {"query": mutation}
    
    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        data = response.json()
        
        if "errors" in data:
            raise Exception(f"GraphQL Error: {data['errors']}")
        
        customer_token = data["data"]["generateCustomerToken"]["token"]
        
        # Push customer token to XCom for next task
        task_instance.xcom_push(key="customer_token", value=customer_token)
        
        return {"customer_token": customer_token}
        
    except requests.exceptions.RequestException as e:
        raise Exception(f"Failed to generate customer token: {str(e)}")

def get_customer_info(**context):
    """Retrieve customer information using authentication token"""
    task_instance = context["task_instance"]
    customer_token = task_instance.xcom_pull(task_ids="generate_customer_token", key="customer_token")
    
    if not customer_token:
        raise Exception("No customer token found from previous task")
    
    url = "http://magento_default/graphql"
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {customer_token}"
    }
    
    query = """
    query {
        customer {
            id
            email
            firstname
            lastname
            created_at
            is_subscribed
            addresses {
                id
                street
                city
                postcode
                telephone
                country_code
            }
        }
    }
    """
    
    payload = {"query": query}
    
    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        data = response.json()
        
        if "errors" in data:
            raise Exception(f"GraphQL Error: {data['errors']}")
        
        customer_info = data["data"]["customer"]
        
        # Push customer info to XCom
        task_instance.xcom_push(key="customer_info", value=customer_info)
        
        return {"customer_info": customer_info}
        
    except requests.exceptions.RequestException as e:
        raise Exception(f"Failed to get customer info: {str(e)}")

with DAG(
    dag_id="sivajik34__magento-airflow__magento_customer_graphql",
    dag_display_name="magento_graphql_customer",
    doc_md="""
    ### Magento GraphQL Customer Pipeline
    
    Creates a Magento customer, generates authentication token, and retrieves customer information using GraphQL operations.
    
    **Steps:**
    1. Create a new customer with predefined details
    2. Generate authentication token for the customer
    3. Retrieve customer information using the token
    """,
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["magento", "graphql", "customer", "e-commerce"],
) as dag:
    
    create_customer_task = PythonOperator(
        task_id="create_customer",
        python_callable=create_customer,
        doc_md="Create a new customer in Magento system with predefined details",
    )
    
    generate_customer_token_task = PythonOperator(
        task_id="generate_customer_token",
        python_callable=generate_customer_token,
        doc_md="Generate authentication token for the created customer",
    )
    
    get_customer_info_task = PythonOperator(
        task_id="get_customer_info",
        python_callable=get_customer_info,
        doc_md="Retrieve customer information using the authentication token",
    )
    
    # Define task dependencies
    create_customer_task >> generate_customer_token_task >> get_customer_info_task