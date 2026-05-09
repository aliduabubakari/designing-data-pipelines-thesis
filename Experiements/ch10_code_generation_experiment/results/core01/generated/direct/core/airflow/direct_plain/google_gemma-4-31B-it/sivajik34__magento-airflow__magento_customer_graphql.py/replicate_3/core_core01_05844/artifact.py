from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Magento API Configuration
MAGENTO_API_URL = "https://magento.example.com/graphql"  # Replace with actual endpoint
MAGENTO_CONN_ID = "magento_default"

def create_customer_task(**context):
    """
    Objective: Create a new customer in Magento system
    Mechanism: http_request
    """
    payload = {
        "query": """
        mutation {
            createCustomer(input: {
                firstname: "John",
                lastname: "Doe",
                email: "john.doe@example.com",
                password: "Airflow@123",
                given_name: "John",
                family_name: "Doe"
            }) {
                customer {
                    email
                }
            }
        }
        """
    }
    
    response = requests.post(MAGENTO_API_URL, json=payload)
    response.raise_for_status()
    data = response.json()
    
    customer_email = data['data']['createCustomer']['customer']['email']
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='customer_email', value=customer_email)
    return customer_email

def generate_customer_token_task(**context):
    """
    Objective: Generate authentication token for the created customer
    Mechanism: http_request
    """
    customer_email = context['ti'].xcom_pull(task_ids='create_customer', key='customer_email')
    if not customer_email:
        # Fallback to the provided parameter if XCom is empty
        customer_email = "john.doe@example.com"

    payload = {
        "query": """
        mutation {
            generateCustomerToken(email: "%s", password: "Airflow@123")
        }
        """ % customer_email
    }
    
    response = requests.post(MAGENTO_API_URL, json=payload)
    response.raise_for_status()
    data = response.json()
    
    token = data['data']['generateCustomerToken']
    context['ti'].xcom_push(key='customer_token', value=token)
    return token

def get_customer_info_task(**context):
    """
    Objective: Retrieve customer information using authentication token
    Mechanism: http_request
    """
    token = context['ti'].xcom_pull(task_ids='generate_customer_token', key='customer_token')
    if not token:
        raise ValueError("Customer token not found in XCom")

    headers = {"Authorization": f"Bearer {token}"}
    payload = {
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
    
    response = requests.post(MAGENTO_API_URL, json=payload, headers=headers)
    response.raise_for_status()
    customer_info = response.json()
    
    context['ti'].xcom_push(key='customer_info', value=customer_info)
    return customer_info

with DAG(
    dag_id='sivajik34__magento-airflow__magento_customer_graphql',
    name='magento_graphql_customer',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    default_args=default_args,
    tags=['e-commerce', 'magento', 'graphql'],
) as dag:

    create_customer = PythonOperator(
        task_id='create_customer',
        python_callable=create_customer_task,
    )

    generate_customer_token = PythonOperator(
        task_id='generate_customer_token',
        python_callable=generate_customer_token_task,
    )

    get_customer_info = PythonOperator(
        task_id='get_customer_info',
        python_callable=get_customer_info_task,
    )

    # Topology: linear
    create_customer >> generate_customer_token >> get_customer_info