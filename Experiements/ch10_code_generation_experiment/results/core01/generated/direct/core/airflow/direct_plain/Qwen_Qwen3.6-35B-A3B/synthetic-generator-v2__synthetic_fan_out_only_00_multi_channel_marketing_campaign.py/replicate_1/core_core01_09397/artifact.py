from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

logger = logging.getLogger(__name__)


def load_customer_segment_csv(**kwargs):
    """Load customer segment data from CSV file source."""
    logger.info("Loading customer segment data from CSV...")
    # In production, read from filesystem connection or cloud storage
    return {"customer_segments": ["segment_a", "segment_b", "segment_c"]}


def send_email_campaign(**kwargs):
    """Send the email campaign to the selected segment."""
    ti = kwargs.get("ti")
    customer_segments = ti.xcom_pull(task_ids="load_customer_segment_csv")
    logger.info(f"Sending email campaign to segments: {customer_segments}")
    # Integration ref: email service
    return {"status": "completed", "campaign_type": "email", "segments": customer_segments}


def send_sms_campaign(**kwargs):
    """Send the SMS campaign to the selected segment."""
    ti = kwargs.get("ti")
    customer_segments = ti.xcom_pull(task_ids="load_customer_segment_csv")
    logger.info(f"Sending SMS campaign to segments: {customer_segments}")
    # Integration ref: SMS API
    return {"status": "completed", "campaign_type": "sms", "segments": customer_segments}


def send_push_notification(**kwargs):
    """Send the push-notification campaign to the selected segment."""
    ti = kwargs.get("ti")
    customer_segments = ti.xcom_pull(task_ids="load_customer_segment_csv")
    logger.info(f"Sending push notification to segments: {customer_segments}")
    # Integration ref: push-notification API
    return {"status": "completed", "campaign_type": "push", "segments": customer_segments}


with DAG(
    dag_id="multi_channel_marketing_campaign",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["marketing", "fan-out"],
) as dag:

    load_task = PythonOperator(
        task_id="load_customer_segment_csv",
        python_callable=load_customer_segment_csv,
    )

    email_task = PythonOperator(
        task_id="send_email_campaign",
        python_callable=send_email_campaign,
    )

    sms_task = PythonOperator(
        task_id="send_sms_campaign",
        python_callable=send_sms_campaign,
    )

    push_task = PythonOperator(
        task_id="send_push_notification",
        python_callable=send_push_notification,
    )

    load_task >> [email_task, sms_task, push_task]