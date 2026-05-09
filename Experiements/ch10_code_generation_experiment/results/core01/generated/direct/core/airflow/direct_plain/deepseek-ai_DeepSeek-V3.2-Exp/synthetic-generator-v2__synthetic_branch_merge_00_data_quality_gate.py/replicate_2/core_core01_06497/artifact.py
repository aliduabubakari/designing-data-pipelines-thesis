import os
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup


def ingest_csv_function(**kwargs) -> Dict[str, Any]:
    """
    Load raw customer CSV data from the source location.
    """
    import pandas as pd
    import logging
    
    logger = logging.getLogger(__name__)
    file_path = "/data/raw/customers_20240101.csv"
    
    logger.info(f"Reading CSV from {file_path}")
    
    # Simulate reading CSV file
    try:
        # In a real implementation, you would read the actual file
        # df = pd.read_csv(file_path)
        # For demonstration, create mock data
        data = {
            "customer_id": [1, 2, 3],
            "name": ["Alice", "Bob", "Charlie"],
            "email": ["alice@example.com", "bob@example.com", "charlie@example.com"]
        }
        df = pd.DataFrame(data)
        
        logger.info(f"Successfully ingested {len(df)} records")
        
        # Store the data in XCom for downstream tasks
        kwargs['ti'].xcom_push(key='ingest_data', value=df.to_dict())
        return {"status": "success", "record_count": len(df)}
    except Exception as e:
        logger.error(f"Failed to ingest CSV: {str(e)}")
        raise


def quality_check_function(**kwargs) -> str:
    """
    Calculate a data-quality score and produce a routing decision.
    Returns either 'production_load' or 'quarantine_and_alert'.
    """
    import pandas as pd
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Retrieve ingested data from XCom
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    if not ingest_data:
        raise ValueError("No data found from ingest_csv task")
    
    df = pd.DataFrame.from_dict(ingest_data)
    logger.info(f"Quality check on {len(df)} records")
    
    # Simulate quality scoring logic
    # In a real implementation, you would implement actual quality metrics
    quality_score = 0.85  # Simulated score between 0 and 1
    
    threshold = 0.8
    if quality_score >= threshold:
        logger.info(f"Quality score {quality_score} >= threshold {threshold} - routing to production")
        return "production_load"
    else:
        logger.info(f"Quality score {quality_score} < threshold {threshold} - routing to quarantine")
        return "quarantine_and_alert"


def production_load_function(**kwargs) -> Dict[str, Any]:
    """
    Load high-quality records to the production destination.
    """
    import pandas as pd
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Retrieve ingested data from XCom
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    if not ingest_data:
        raise ValueError("No data found from ingest_csv task")
    
    df = pd.DataFrame.from_dict(ingest_data)
    logger.info(f"Loading {len(df)} records to production")
    
    # Simulate production load
    # In a real implementation, you would write to database, data warehouse, etc.
    logger.info("Production load completed successfully")
    
    return {"status": "success", "loaded_records": len(df)}


def quarantine_and_alert_function(**kwargs) -> Dict[str, Any]:
    """
    Move low-quality records into a quarantine area for follow-up.
    """
    import pandas as pd
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Retrieve ingested data from XCom
    ti = kwargs['ti']
    ingest_data = ti.xcom_pull(task_ids='ingest_csv', key='ingest_data')
    
    if not ingest_data:
        raise ValueError("No data found from ingest_csv task")
    
    df = pd.DataFrame.from_dict(ingest_data)
    logger.info(f"Quarantining {len(df)} records")
    
    # Simulate quarantine process
    # In a real implementation, you would move data to quarantine storage
    logger.info("Quarantine completed successfully")
    
    return {"status": "success", "quarantined_records": len(df)}


def cleanup_function(**kwargs) -> Dict[str, Any]:
    """
    Remove temporary resources after either branch completes.
    """
    import logging
    
    logger = logging.getLogger(__name__)
    
    # In a real implementation, you would clean up temporary files, connections, etc.
    logger.info("Cleaning up temporary resources")
    
    # Check if we have data from either branch
    ti = kwargs['ti']
    
    try:
        production_status = ti.xcom_pull(task_ids='production_load', key='return_value')
        if production_status:
            logger.info("Cleaning up after production load branch")
    except:
        pass
    
    try:
        quarantine_status = ti.xcom_pull(task_ids='quarantine_and_alert', key='return_value')
        if quarantine_status:
            logger.info("Cleaning up after quarantine branch")
    except:
        pass
    
    return {"status": "success", "cleanup_completed": True}


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    default_args=default_args,
    description='Data Quality Gate Pipeline',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_quality', 'branch_merge'],
) as dag:
    
    # Task 1: Ingest CSV
    ingest_csv = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv_function,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 2: Quality Check (Branching)
    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check_function,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 3: Production Load
    production_load = PythonOperator(
        task_id='production_load',
        python_callable=production_load_function,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 4: Quarantine and Alert
    quarantine_and_alert = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert_function,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 5: Send Alert Email
    send_alert_email = EmailOperator(
        task_id='send_alert_email',
        to='data-stewards@company.com',
        subject='Data Quality Alert - Customer Data',
        html_content="""
        <h3>Data Quality Alert</h3>
        <p>A customer data batch has been quarantined due to quality issues.</p>
        <p>Please review the quarantined data and take appropriate action.</p>
        <p>DAG: {{ dag.dag_id }}</p>
        <p>Execution Date: {{ ds }}</p>
        """,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 6: Cleanup
    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_function,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define task dependencies
    ingest_csv >> quality_check
    
    # Branching logic
    quality_check >> [production_load, quarantine_and_alert]
    
    # Quarantine branch
    quarantine_and_alert >> send_alert_email >> cleanup
    
    # Production branch
    production_load >> cleanup