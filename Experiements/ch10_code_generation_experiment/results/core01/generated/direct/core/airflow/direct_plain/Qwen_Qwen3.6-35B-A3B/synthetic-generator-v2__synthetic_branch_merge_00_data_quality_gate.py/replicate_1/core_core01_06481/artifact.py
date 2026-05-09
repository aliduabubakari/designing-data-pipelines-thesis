from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta


def ingest_csv_callable(**kwargs):
    """Ingest raw customer CSV data from the source location."""
    # In production, this would read /data/raw/customers_20240101.csv
    # and return parsed records or a status dictionary.
    return {"status": "ingested", "source": "/data/raw/customers_20240101.csv"}


def quality_check_callable(**kwargs):
    """Calculate data-quality score and produce a routing decision."""
    # Simulated quality assessment logic.
    # Returns the task_id of the next step to execute based on the score.
    # Replace with actual scoring/threshold logic.
    return "production_load"


def production_load_callable(**kwargs):
    """Load high-quality records to the production destination."""
    return {"status": "loaded", "destination": "production_db"}


def quarantine_and_alert_callable(**kwargs):
    """Move low-quality records into a quarantine area for follow-up."""
    return {"status": "quarantined", "destination": "quarantine_bucket"}


def cleanup_callable(**kwargs):
    """Remove temporary resources after either branch completes."""
    return {"status": "cleaned"}


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="data_quality_gate",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["data_quality", "batch", "branch_merge"],
    doc_md="""\
    # Data Quality Gate Pipeline
    Ingests a customer CSV batch, assesses quality, routes the batch either to
    production loading or quarantine, alerts data stewards on the quarantine path,
    and converges at cleanup.
    """,
) as dag:
    ingest_csv = PythonOperator(
        task_id="ingest_csv",
        python_callable=ingest_csv_callable,
    )

    quality_check = BranchPythonOperator(
        task_id="quality_check",
        python_callable=quality_check_callable,
    )

    production_load = PythonOperator(
        task_id="production_load",
        python_callable=production_load_callable,
    )

    quarantine_and_alert = PythonOperator(
        task_id="quarantine_and_alert",
        python_callable=quarantine_and_alert_callable,
    )

    send_alert_email = EmailOperator(
        task_id="send_alert_email",
        to="data-stewards@company.com",
        subject="Data Quality Alert - Customer Data",
        html_content="<p>Customer data batch has been quarantined for review.</p>",
        email_conn_id="email_default",
    )

    cleanup = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup_callable,
    )

    # Define explicit dependencies
    ingest_csv >> quality_check
    quality_check >> [production_load, quarantine_and_alert]
    production_load >> cleanup
    quarantine_and_alert >> send_alert_email
    send_alert_email >> cleanup