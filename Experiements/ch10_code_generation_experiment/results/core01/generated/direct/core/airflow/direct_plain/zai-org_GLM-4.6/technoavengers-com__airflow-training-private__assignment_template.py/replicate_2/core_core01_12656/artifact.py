from __future__ import annotations

import json
from datetime import datetime

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2023, 1, 1, tz="UTC"),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=5),
}

with DAG(
    dag_id="assignment_solution",
    default_args=default_args,
    description="Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data",
    schedule_interval="@daily",
    catchup=False,
    tags=["assignment", "api", "postgres"],
) as dag:
    
    get_user = HttpOperator(
        task_id="get_user",
        http_conn_id="http_default",
        endpoint="api/users/2",
        method="GET",
        log_response=True,
        response_check=lambda response: response.status_code == 200,
    )

    def process_user_data(**context):
        """Process and transform user data from API response."""
        ti = context["ti"]
        response_data = ti.xcom_pull(task_ids="get_user")
        
        if isinstance(response_data, str):
            response_data = json.loads(response_data)
        
        # Extract user data from the response
        user_data = response_data.get("data", {})
        
        # Process the data
        processed_data = {
            "firstname": user_data.get("first_name", ""),
            "lastname": user_data.get("last_name", ""),
            "email": user_data.get("email", ""),
        }
        
        # Push processed data to XCom
        ti.xcom_push(key="processed_data", value=processed_data)
        return processed_data

    process_user = PythonOperator(
        task_id="process_user",
        python_callable=process_user_data,
    )

    create_table = PostgresOperator(
        task_id="create_table",
        postgres_conn_id="postgres_default",
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                firstname VARCHAR(100) NOT NULL,
                lastname VARCHAR(100) NOT NULL,
                email VARCHAR(255) NOT NULL UNIQUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    def get_insert_sql(**context):
        """Generate SQL for inserting processed user data."""
        ti = context["ti"]
        processed_data = ti.xcom_pull(task_ids="process_user", key="processed_data")
        
        if not processed_data:
            raise ValueError("No processed data found")
        
        # Generate INSERT statement with parameters
        sql = """
            INSERT INTO users (firstname, lastname, email)
            VALUES (%(firstname)s, %(lastname)s, %(email)s)
            ON CONFLICT (email) DO NOTHING;
        """
        
        return sql, processed_data

    def insert_user_data(**context):
        """Insert processed user data into PostgreSQL table."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        sql, params = get_insert_sql(**context)
        
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        postgres_hook.run(sql, parameters=params)

    insert_data = PythonOperator(
        task_id="insert_data",
        python_callable=insert_user_data,
    )

    # Define task dependencies
    get_user >> process_user >> create_table >> insert_data