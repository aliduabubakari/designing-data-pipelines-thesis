from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.providers.common.sql.hooks.sql import DbApiHook

def extract_incremental(**context):
    hook = DbApiHook(conn_id='database_conn')
    sql = "SELECT * FROM orders WHERE order_date = %(order_date)s;"
    order_date = context['ds']
    with hook.get_conn() as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql, {'order_date': order_date})
            rows = cursor.fetchall()
            if rows:
                data = [dict(zip([desc[0] for desc in cursor.description], row)) for row in rows]
            else:
                data = []
    return data

def transform(**context):
    extracted_data = context['task_instance'].xcom_pull(task_ids='extract_incremental')
    transformed_data = []
    for row in extracted_data:
        row['transformed_at'] = datetime.now().isoformat()
        transformed_data.append(row)
    return transformed_data

def load(**context):
    transformed_data = context['task_instance'].xcom_pull(task_ids='transform')
    if not transformed_data:
        return
    hook = DbApiHook(conn_id='database_conn')
    columns = transformed_data[0].keys()
    placeholders = ', '.join(['%s'] * len(columns))
    column_names = ', '.join(columns)
    sql = f"INSERT INTO fact_orders ({column_names}) VALUES ({placeholders})"
    with hook.get_conn() as conn:
        with conn.cursor() as cursor:
            for row in transformed_data:
                values = tuple(row[col] for col in columns)
                cursor.execute(sql, values)
        conn.commit()

with DAG(
    dag_id='database_partition_check_etl',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    default_args={
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
    },
    tags=['orders_etl'],
) as dag:

    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="SELECT 1 FROM orders WHERE order_date = '{{ ds }}' LIMIT 1;",
        timeout=3600,
        poke_interval=300,
    )

    extract_incremental_task = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental,
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id='load',
        python_callable=load,
    )

    wait_partition >> extract_incremental_task >> transform_task >> load_task