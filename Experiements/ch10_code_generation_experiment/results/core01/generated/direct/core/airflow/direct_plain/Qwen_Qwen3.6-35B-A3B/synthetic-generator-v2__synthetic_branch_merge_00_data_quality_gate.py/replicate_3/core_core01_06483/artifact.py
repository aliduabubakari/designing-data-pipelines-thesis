import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator

logger = logging.getLogger(__name__)


def ingest_csv(**context):
    logger.info("Ingesting CSV from /data/raw/customers_20240101.csv")
    data = {"records": 1000, "status": "success"}
    context["ti"].xcom_push(key="ingest_data", value=data)
    return data


def quality_check(**context):
    logger.info("Running quality check on ingested data")
    quality_score = 0.95
    decision = "production_load" if quality_score >= 0.9 else "quarantine_and_alert"
    context["ti"].xcom_push(key="quality_decision", value=decision)
    return decision


def production_load(**context):
    logger.info("Loading high-quality records to production destination")
    status = "completed"
    context["ti"].xcom_push(key="production_load_status", value=status)
    return status


def quarantine_and_alert(**context):
    logger.info("Moving low-quality records to quarantine area")
    status = "quarantined"
    context["ti"].xcom_push(key="quarantine_status", value=status)
    return status


def cleanup(**context):
    logger.info("Cleaning up temporary resources after branch convergence")
    status = "cleaned"
    context["ti"].xcom_push(key="cleanup_status", value=status)
    return status


default_args = {
    "start_date": datetime(2024, 1, 1),
    "schedule_interval": "@daily",
    "catchup": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate",
    default_args=default_args,
    description="Data Quality Gate Pipeline",
    schedule_interval="@daily",
    catchup=False,
    tags=["data_quality", "batch"],
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_csv",
        python_callable=ingest_csv,
    )

    quality_task = BranchPythonOperator(
        task_id="quality_check",
        python_callable=quality_check,
    )

    prod_task = PythonOperator(
        task_id="production_load",
        python_callable=production_load,
    )

    quarantine_task = PythonOperator(
        task_id="quarantine_and_alert",
        python_callable=quarantine_and_alert,
    )

    email_task = EmailOperator(
        task_id="send_alert_email",
        to="data-stewards@company.com",
        subject="Data Quality Alert - Customer Data",
        html_content="<p>Data quality alert: batch quarantined.</p>",
    )

    cleanup_task = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup,
    )

    ingest_task >> quality_task
    quality_task >> [prod_task, quarantine_task]
    quarantine_task >> email_task
    prod_task >> cleanup_task
    email_task >> cleanup_task