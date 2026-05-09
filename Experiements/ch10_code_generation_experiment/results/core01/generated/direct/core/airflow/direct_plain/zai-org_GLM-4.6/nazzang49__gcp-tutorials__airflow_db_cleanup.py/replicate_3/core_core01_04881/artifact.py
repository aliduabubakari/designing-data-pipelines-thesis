from __future__ import annotations

import datetime
import logging
from typing import Any

from airflow.models.dag import DAG
from airflow.models.variable import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.session import provide_session
from sqlalchemy import func, text
from sqlalchemy.orm import Session

from airflow.models import (
    BaseJob,
    DagModel,
    DagRun,
    ImportError,
    Log,
    RenderedTaskInstanceFields,
    SlaMiss,
    TaskFail,
    TaskInstance,
    TaskReschedule,
    XCom,
)

DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

logger = logging.getLogger(__name__)


def print_configuration(**kwargs: Any) -> dict[str, Any]:
    """Load and validate configuration parameters for the cleanup process."""
    max_db_entry_age_in_days = Variable.get(
        "airflow_db_cleanup__max_db_entry_age_in_days",
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS,
        deserialize_json=True,
    )
    
    max_date = datetime.datetime.now() - datetime.timedelta(days=int(max_db_entry_age_in_days))
    
    logger.info(f"Configuration loaded:")
    logger.info(f"  max_db_entry_age_in_days: {max_db_entry_age_in_days}")
    logger.info(f"  max_date: {max_date}")
    logger.info(f"  ENABLE_DELETE: {ENABLE_DELETE}")
    logger.info(f"  PRINT_DELETES: {PRINT_DELETES}")
    
    return {"max_date": max_date}


@provide_session
def cleanup_table(
    model_class: Any,
    max_date: datetime.datetime,
    age_check_column: str = "execution_date",
    keep_last: int = 0,
    keep_last_filters: dict[str, Any] | None = None,
    keep_last_group_by: list[str] | None = None,
    do_not_delete_by_dag_id: list[str] | None = None,
    session: Session = None,
) -> None:
    """Generic cleanup function for Airflow metadata tables."""
    if not ENABLE_DELETE:
        logger.info("ENABLE_DELETE is False, skipping cleanup")
        return
    
    # Build base query
    query = session.query(model_class)
    
    # Apply age filter
    if hasattr(model_class, age_check_column):
        query = query.filter(getattr(model_class, age_check_column) < max_date)
    
    # Apply keep last logic if specified
    if keep_last > 0 and keep_last_group_by:
        # Get the latest records to keep
        subquery = (
            session.query(
                *[
                    getattr(model_class, col)
                    for col in keep_last_group_by
                ],
                func.row_number().over(
                    partition_by=[getattr(model_class, col) for col in keep_last_group_by],
                    order_by=getattr(model_class, age_check_column).desc()
                ).label('rn')
            )
        )
        
        if keep_last_filters:
            for key, value in keep_last_filters.items():
                if hasattr(model_class, key):
                    subquery = subquery.filter(getattr(model_class, key) == value)
        
        subquery = subquery.subquery()
        
        # Exclude the latest records from deletion
        latest_ids = [
            row[0] for row in
            session.query(model_class.id)
            .join(subquery, model_class.id == subquery.c.id)
            .filter(subquery.c.rn <= keep_last)
            .all()
        ]
        
        if latest_ids:
            query = query.filter(~model_class.id.in_(latest_ids))
    
    # Apply do_not_delete_by_dag_id filter if specified
    if do_not_delete_by_dag_id and hasattr(model_class, 'dag_id'):
        query = query.filter(~model_class.dag_id.in_(do_not_delete_by_dag_id))
    
    # Count records to be deleted
    count = query.count()
    
    if PRINT_DELETES or count > 0:
        logger.info(f"Will delete {count} records from {model_class.__name__}")
    
    # Delete records
    if count > 0:
        query.delete(synchronize_session=False)
        session.commit()
        logger.info(f"Deleted {count} records from {model_class.__name__}")


def cleanup_dag_run(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old DagRun entries from the metadata database."""
    cleanup_table(
        model_class=DagRun,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_task_instance(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old TaskInstance entries from the metadata database."""
    cleanup_table(
        model_class=TaskInstance,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_log(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old Log entries from the metadata database."""
    cleanup_table(
        model_class=Log,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_xcom(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old XCom entries from the metadata database."""
    cleanup_table(
        model_class=XCom,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_sla_miss(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old SlaMiss entries from the metadata database."""
    cleanup_table(
        model_class=SlaMiss,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_dag_model(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old DagModel entries from the metadata database."""
    cleanup_table(
        model_class=DagModel,
        max_date=max_date,
        age_check_column="last_parsed",
        keep_last=0,
    )


def cleanup_task_reschedule(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old TaskReschedule entries from the metadata database."""
    cleanup_table(
        model_class=TaskReschedule,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_task_fail(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old TaskFail entries from the metadata database."""
    cleanup_table(
        model_class=TaskFail,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_rendered_task_instance_fields(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old RenderedTaskInstanceFields entries from the metadata database."""
    cleanup_table(
        model_class=RenderedTaskInstanceFields,
        max_date=max_date,
        age_check_column="execution_date",
        keep_last=0,
    )


def cleanup_import_error(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old ImportError entries from the metadata database."""
    cleanup_table(
        model_class=ImportError,
        max_date=max_date,
        age_check_column="timestamp",
        keep_last=0,
        do_not_delete_by_dag_id=[],  # Add specific DAG IDs to exclude if needed
    )


def cleanup_base_job(max_date: datetime.datetime, **kwargs: Any) -> None:
    """Clean up old Job/BaseJob entries from the metadata database."""
    cleanup_table(
        model_class=BaseJob,
        max_date=max_date,
        age_check_column="start_date",
        keep_last=0,
    )


@provide_session
def cleanup_sessions(session: Session = None, **kwargs: Any) -> None:
    """Clean up expired sessions from the session table."""
    if not ENABLE_DELETE:
        logger.info("ENABLE_DELETE is False, skipping session cleanup")
        return
    
    # Delete expired sessions
    result = session.execute(
        text("DELETE FROM session WHERE expires < NOW()")
    )
    count = result.rowcount
    session.commit()
    
    if count > 0:
        logger.info(f"Deleted {count} expired sessions")


@provide_session
def analyze_query(session: Session = None, **kwargs: Any) -> None:
    """Run database analyze to update statistics after cleanup operations."""
    logger.info("Running ANALYZE to update database statistics")
    
    # Analyze all tables
    tables = [
        "dag_run", "task_instance", "log", "xcom", "sla_miss",
        "dag", "task_reschedule", "task_fail", "rendered_task_instance_fields",
        "import_error", "job", "session"
    ]
    
    for table in tables:
        try:
            session.execute(text(f"ANALYZE {table}"))
            session.commit()
            logger.info(f"Analyzed table: {table}")
        except Exception as e:
            logger.warning(f"Failed to analyze table {table}: {str(e)}")


with DAG(
    dag_id="nazzang49__gcp-tutorials__airflow_db_cleanup",
    schedule="@daily",
    catchup=False,
    start_date=datetime.datetime(2023, 1, 1),
    tags=["maintenance", "database", "cleanup"],
    doc_md="""
    Periodically clean out old metadata entries from various database tables 
    to prevent excessive data accumulation in the metadata store.
    """,
) as dag:
    
    print_configuration_task = PythonOperator(
        task_id="print_configuration",
        python_callable=print_configuration,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_dag_run_task = PythonOperator(
        task_id="cleanup_DagRun",
        python_callable=cleanup_dag_run,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_task_instance_task = PythonOperator(
        task_id="cleanup_TaskInstance",
        python_callable=cleanup_task_instance,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_log_task = PythonOperator(
        task_id="cleanup_Log",
        python_callable=cleanup_log,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_xcom_task = PythonOperator(
        task_id="cleanup_XCom",
        python_callable=cleanup_xcom,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_sla_miss_task = PythonOperator(
        task_id="cleanup_SlaMiss",
        python_callable=cleanup_sla_miss,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_dag_model_task = PythonOperator(
        task_id="cleanup_DagModel",
        python_callable=cleanup_dag_model,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_task_reschedule_task = PythonOperator(
        task_id="cleanup_TaskReschedule",
        python_callable=cleanup_task_reschedule,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_task_fail_task = PythonOperator(
        task_id="cleanup_TaskFail",
        python_callable=cleanup_task_fail,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_rendered_task_instance_fields_task = PythonOperator(
        task_id="cleanup_RenderedTaskInstanceFields",
        python_callable=cleanup_rendered_task_instance_fields,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_import_error_task = PythonOperator(
        task_id="cleanup_ImportError",
        python_callable=cleanup_import_error,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_base_job_task = PythonOperator(
        task_id="cleanup_BaseJob",
        python_callable=cleanup_base_job,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    cleanup_sessions_task = PythonOperator(
        task_id="cleanup_sessions",
        python_callable=cleanup_sessions,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    analyze_query_task = PythonOperator(
        task_id="analyze_query",
        python_callable=analyze_query,
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    
    # Set up dependencies
    print_configuration_task >> [
        cleanup_dag_run_task,
        cleanup_task_instance_task,
        cleanup_log_task,
        cleanup_xcom_task,
        cleanup_sla_miss_task,
        cleanup_dag_model_task,
        cleanup_task_reschedule_task,
        cleanup_task_fail_task,
        cleanup_rendered_task_instance_fields_task,
        cleanup_import_error_task,
        cleanup_base_job_task,
    ]
    
    cleanup_sessions_task  # This runs independently
    
    [
        cleanup_dag_run_task,
        cleanup_task_instance_task,
        cleanup_log_task,
        cleanup_xcom_task,
        cleanup_sla_miss_task,
        cleanup_dag_model_task,
        cleanup_task_reschedule_task,
        cleanup_task_fail_task,
        cleanup_rendered_task_instance_fields_task,
        cleanup_import_error_task,
        cleanup_base_job_task,
        cleanup_sessions_task,
    ] >> analyze_query_task