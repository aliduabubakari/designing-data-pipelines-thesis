from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import os
import json
import requests
import redis
import csv
import sqlite3

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
    'catchup': False,
}

dag = DAG(
    'global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['government_data', 'etl', 'batch'],
)

start_global = EmptyOperator(
    task_id='start_global',
    dag=dag,
)

end_global = EmptyOperator(
    task_id='end_global',
    dag=dag,
)

# Ingestion Pipeline
with TaskGroup('ingestion_pipeline', dag=dag) as ingestion_pipeline:
    ingestion_start = EmptyOperator(
        task_id='start',
        dag=dag,
    )
    
    get_city_code_geo = BashOperator(
        task_id='get_city_code_geo',
        bash_command='curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv',
        dag=dag,
    )
    
    get_nuclear_json = BashOperator(
        task_id='get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/',
        dag=dag,
    )
    
    get_thermal_json = BashOperator(
        task_id='get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/',
        dag=dag,
    )
    
    get_death_resource_list = PythonOperator(
        task_id='get_death_resource_list',
        python_callable=lambda: requests.get('https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5').json(),
        dag=dag,
    )
    
    get_nuclear_data = PythonOperator(
        task_id='get_nuclear_data',
        python_callable=lambda: None,
        dag=dag,
    )
    
    get_death_resources = PythonOperator(
        task_id='get_death_resources',
        python_callable=lambda: None,
        dag=dag,
    )
    
    get_thermal_data = PythonOperator(
        task_id='get_thermal_data',
        python_callable=lambda: None,
        dag=dag,
    )
    
    ingestion_end = EmptyOperator(
        task_id='end',
        dag=dag,
    )
    
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_city_code_geo, get_nuclear_data, get_death_resources, get_thermal_data] >> ingestion_end

# Staging Pipeline
with TaskGroup('staging_pipeline', dag=dag) as staging_pipeline:
    staging_start = EmptyOperator(
        task_id='start',
        dag=dag,
    )
    
    import_nuclear_clean_data = PythonOperator(
        task_id='import_nuclear_clean_data',
        python_callable=lambda: None,
        dag=dag,
    )
    
    import_thermal_clean_data = PythonOperator(
        task_id='import_thermal_clean_data',
        python_callable=lambda: None,
        dag=dag,
    )
    
    create_power_plants_table = PostgresOperator(
        task_id='create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_power_plant_table.sql',
        dag=dag,
    )
    
    create_death_table = PostgresOperator(
        task_id='create_death_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_death_table.sql',
        dag=dag,
    )
    
    load_data_from_ingestion = PythonOperator(
        task_id='load_data_from_ingestion',
        python_callable=lambda: None,
        dag=dag,
    )
    
    cleanse_death_data = PythonOperator(
        task_id='cleanse_death_data',
        python_callable=lambda: None,
        dag=dag,
    )
    
    death_emptiness_check = BranchPythonOperator(
        task_id='death_emptiness_check',
        python_callable=lambda: 'store_deaths_in_postgres' if os.path.getsize('dags/sql/tmp/death_insert.sql') > 0 else 'staging_end',
        dag=dag,
    )
    
    store_deaths_in_postgres = PostgresOperator(
        task_id='store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql',
        dag=dag,
    )
    
    clean_tmp_death_files = PythonOperator(
        task_id='clean_tmp_death_files',
        python_callable=lambda: None,
        dag=dag,
    )
    
    create_plant_persist_sql_query = PythonOperator(
        task_id='create_plant_persist_sql_query',
        python_callable=lambda: None,
        dag=dag,
    )
    
    store_plants_in_postgres = PostgresOperator(
        task_id='store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/plant_insert.sql',
        dag=dag,
    )
    
    staging_end = EmptyOperator(
        task_id='staging_end',
        dag=dag,
    )
    
    staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
    import_nuclear_clean_data >> import_thermal_clean_data
    import_thermal_clean_data >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query
    create_plant_persist_sql_query >> store_plants_in_postgres
    store_plants_in_postgres >> staging_end
    create_death_table >> load_data_from_ingestion
    load_data_from_ingestion >> cleanse_death_data
    cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

start_global >> ingestion_pipeline
ingestion_pipeline >> staging_pipeline
staging_pipeline >> end_global