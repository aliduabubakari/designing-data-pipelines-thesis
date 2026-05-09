from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

# Configuration for Magento API
MAGENTO_API_URL = "https://magento.example.com/graphql"
MAGENTO_CONN_ID = "magento_default"

def create_customer_task(**context):
    """
    Creates a new customer in Magento using GraphQL.
    """
    query = """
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
    response = requests.post(MAGENTO_API_URL, json={'query': query})
    response.raise_for_status()
    result = response.json()
    
    customer_email = result.get('data', {}).get('createCustomer', {}).get('customer', {}).get('email')
    if not customer_email:
        raise Exception("Failed to retrieve customer email from response")
    
    context['ti'].xcom_push(key='customer_email', value=customer_email)

def generate_customer_token_task(**context):
    """
    Generates an authentication token for the created customer.
    """
    customer_email = context['ti'].xcom_pull(task_ids='create_customer', key='customer_email')
    if not customer_email:
        raise ValueError("customer_email not found in XCom")

    query = """
    mutation {
      generateCustomerToken(email: "%s", password: "Airflow@123") {
        token
      }
    }
    """ % customer_email
    
    response = requests.post(MAGENTO_API_URL, json={'query': query})
    response.raise_for_status()
    result = response.json()
    
    token = result.get('data', {}).get('generateCustomerToken', {}).get('token')
    if not token:
        raise Exception("Failed to generate customer token")
    
    context['ti'].xcom_push(key='customer_token', value=token)

def get_customer_info_task(**context):
    """
    Retrieves customer information using the authentication token.
    """
    token = context['ti'].xcom_pull(task_ids='generate_customer_token', key='customer_token')
    if not token:
        raise ValueError("customer_token not found in XCom")

    query = """
    query {
      customer {
        firstname
        lastname
        email
      }
    }
    """
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.post(MAGENTO_API_URL, json={'query': query}, headers=headers)
    response.raise_for_status()
    result = response.json()
    
    customer_info = result.get('data', {}).get('customer')
    if not customer_info:
        raise Exception("Failed to retrieve customer info")
    
    print(f"Customer Info Retrieved: {customer_info}")
    return customer_info

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 8, 22),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='sivajik34__magento-airflow__magento_customer_graphql',
    name='magento_graphql_customer',
    default_args=default_args,
    description='Creates a Magento customer, generates authentication token, and retrieves customer information',
    schedule_interval=None,
    catchup=False,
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

    create_customer >> generate_customer_token >> get_customer_info