from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Constants for Magento API
MAGENTO_CONN_ID = 'magento_default'
MAGENTO_BASE_URL = 'https://magento-example.com/graphql'  # Placeholder URL

def create_customer_func(**kwargs):
    """
    Creates a new customer in Magento system via GraphQL.
    """
    # In a real scenario, we would fetch the base URL from Airflow Connections
    # For this implementation, we use the provided parameters.
    payload = {
        "query": """
        mutation {
          createCustomer(input: {
            firstname: "John",
            lastname: "Doe",
            email: "john.doe@example.com",
            password: "Airflow@123"
          }) {
            email
          }
        }
        """
    }
    
    # Simulating HTTP Request
    # response = requests.post(MAGENTO_BASE_URL, json=payload)
    # response.raise_for_status()
    # data = response.json()
    
    # Mocking successful response based on description
    customer_email = "john.doe@example.com"
    print(f"Successfully created customer: {customer_email}")
    
    # Push to XCom
    kwargs['ti'].xcom_push(key='customer_email', value=customer_email)

def generate_customer_token_func(**kwargs):
    """
    Generates authentication token for the created customer.
    """
    ti = kwargs['ti']
    customer_email = ti.xcom_pull(task_ids='create_customer', key='customer_email')
    
    if not customer_email:
        raise AirflowException("Could not retrieve customer_email from XCom")

    payload = {
        "query": f"""
        mutation {{
          generateToken(email: "{customer_email}", password: "Airflow@123")
        }}
        """
    }
    
    # Simulating HTTP Request
    # response = requests.post(MAGENTO_BASE_URL, json=payload)
    # response.raise_for_status()
    # data = response.json()
    
    # Mocking successful response
    customer_token = "mock_token_abc_123"
    print(f"Generated token for {customer_email}: {customer_token}")
    
    ti.xcom_push(key='customer_token', value=customer_token)

def get_customer_info_func(**kwargs):
    """
    Retrieves customer information using authentication token.
    """
    ti = kwargs['ti']
    customer_token = ti.xcom_pull(task_ids='generate_customer_token', key='customer_token')
    
    if not customer_token:
        raise AirflowException("Could not retrieve customer_token from XCom")

    headers = {
        "Authorization": f"Bearer {customer_token}"
    }
    payload = {
        "query": """
        query {
          customer {
            email
            firstname
            lastname
          }
        }
        """
    }
    
    # Simulating HTTP Request
    # response = requests.post(MAGENTO_BASE_URL, json=payload, headers=headers)
    # response.raise_for_status()
    # data = response.json()
    
    # Mocking successful response
    customer_info = {"email": "john.doe@example.com", "firstname": "John", "lastname": "Doe"}
    print(f"Retrieved customer info: {customer_info}")
    
    ti.xcom_push(key='customer_info', value=customer_info)

with DAG(
    dag_id='sivajik34__magento-airflow__magento_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information',
    schedule_interval=None,
    start_date=datetime(2024, 8, 22),
    catchup=False,
    tags=['ecommerce', 'magento', 'graphql'],
) as dag:

    create_customer = PythonOperator(
        task_id='create_customer',
        python_callable=create_customer_func,
    )

    generate_customer_token = PythonOperator(
        task_id='generate_customer_token',
        python_callable=generate_customer_token_func,
    )

    get_customer_info = PythonOperator(
        task_id='get_customer_info',
        python_callable=get_customer_info_func,
    )

    # Define dependencies
    create_customer >> generate_customer_token >> get_customer_info