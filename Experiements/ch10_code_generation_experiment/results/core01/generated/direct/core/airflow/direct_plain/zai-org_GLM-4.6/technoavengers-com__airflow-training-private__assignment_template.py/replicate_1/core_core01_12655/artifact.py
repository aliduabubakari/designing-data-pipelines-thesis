from __future__ import annotations

import json
from datetime import datetime, timedelta

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2023, 1, 1, tz="UTC"),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="assignment_solution",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["assignment", "api", "postgres"],
    description="Fetches user data from API, processes it, creates PostgreSQL table, and inserts processed data",
) as dag:
    
    get_user = SimpleHttpOperator(
        task_id="get_user",
        http_conn_id="reqres_default",
        endpoint="api/users/2",
        method="GET",
        log_response=True,
        response_check=lambda response: "data" in response.json(),
    )

    def process_user_data(**context):
        """Process and transform user data from API response."""
        ti = context["task_instance"]
        http_response = ti.xcom_pull(task_ids="get_user", key="return_value")
        
        if isinstance(http_response, str):
            response_data = json.loads(http_response)
        else:
            response_data = http_response
            
        user_data = response_data.get("data", {})
        
        processed_data = {
            "firstname": user_data.get("first_name", ""),
            "lastname": user_data.get("last_name", ""),
            "email": user_data.get("email", ""),
        }
        
        ti.xcom_push(key="processed_user_data", value=processed_data)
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
                firstname VARCHAR(100),
                lastname VARCHAR(100),
                email VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    def insert_user_data(**context):
        """Insert processed user data into PostgreSQL table."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        ti = context["task_instance"]
        processed_data = ti.xcom_pull(task_ids="process_user", key="processed_user_data")
        
        if not processed_data:
            raise ValueError("No processed data found")
            
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        
        insert_sql = """
            INSERT INTO users (firstname, lastname, email)
            VALUES (%(firstname)s, %(lastname)s, %(email)s);
        """
        
        postgres_hook.run(insert_sql, parameters=processed_data)
        return f"Inserted user: {processed_data['firstname']} {processed_data['lastname']}"

    insert_data = PythonOperator(
        task_id="insert_data",
        python_callable=insert_user_data,
    )

    get_user >> process_user >> create_table >> insert_data