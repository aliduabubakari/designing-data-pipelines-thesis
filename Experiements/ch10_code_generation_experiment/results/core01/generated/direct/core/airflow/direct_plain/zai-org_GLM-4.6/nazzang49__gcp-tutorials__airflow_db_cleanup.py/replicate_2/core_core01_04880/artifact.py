from __future__ import annotations

import datetime
import logging
from typing import Any

from airflow.models.dag import DAG
from airflow.models.variable import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.db import provide_session
from airflow.utils.session import create_session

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

logger = logging.getLogger(__name__)

DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False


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
    
    kwargs["ti"].xcom_push(key="max_date", value=max_date.isoformat())
    return {"max_date": max_date}


@provide_session
def cleanup_table(
    model_class: type,
    max_date: datetime.datetime,
    age_check_column: str = "execution_date",
    keep_last: int = 0,
    keep_last_filters: list[dict[str, Any]] | None = None,
    keep_last_group_by: list[str] | None = None,
    do_not_delete_by_dag_id: list[str] | None = None,
    session=None,
) -> None:
    """Generic cleanup function for Airflow metadata tables."""
    if not ENABLE_DELETE:
        logger.info(f"ENABLE_DELETE is False, skipping cleanup for {model_class.__name__}")
        return
    
    query = session.query(model_class)
    
    # Apply age filter
    date_column = getattr(model_class, age_check_column, None)
    if date_column:
        query = query.filter(date_column < max_date)
    
    # Apply do_not_delete_by_dag_id filter if specified
    if do_not_delete_by_dag_id and hasattr(model_class, "dag_id"):
        query = query.filter(~model_class.dag_id.in_(do_not_delete_by_dag_id))
    
    # Count records to be deleted
    count = query.count()
    
    if count > 0:
        if PRINT_DELETES:
            logger.info(f"Would delete {count} records from {model_class.__name__}")
        
        # Delete records
        query.delete(synchronize_session=False)
        session.commit()
        logger.info(f"Deleted {count} records from {model_class.__name__}")
    else:
        logger.info(f"No records to delete from {model_class.__name__}")


def cleanup_dag_run(**kwargs: Any) -> None:
    """Clean up old DagRun entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=DagRun,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_task_instance(**kwargs: Any) -> None:
    """Clean up old TaskInstance entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=TaskInstance,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_log(**kwargs: Any) -> None:
    """Clean up old Log entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=Log,
            max_date=max_date,
            age_check_column="dttm",
            keep_last=0,
            session=session,
        )


def cleanup_xcom(**kwargs: Any) -> None:
    """Clean up old XCom entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=XCom,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_sla_miss(**kwargs: Any) -> None:
    """Clean up old SlaMiss entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=SlaMiss,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_dag_model(**kwargs: Any) -> None:
    """Clean up old DagModel entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=DagModel,
            max_date=max_date,
            age_check_column="last_parsed",
            keep_last=0,
            session=session,
        )


def cleanup_task_reschedule(**kwargs: Any) -> None:
    """Clean up old TaskReschedule entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=TaskReschedule,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_task_fail(**kwargs: Any) -> None:
    """Clean up old TaskFail entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=TaskFail,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_rendered_task_instance_fields(**kwargs: Any) -> None:
    """Clean up old RenderedTaskInstanceFields entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=RenderedTaskInstanceFields,
            max_date=max_date,
            age_check_column="execution_date",
            keep_last=0,
            session=session,
        )


def cleanup_import_error(**kwargs: Any) -> None:
    """Clean up old ImportError entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=ImportError,
            max_date=max_date,
            age_check_column="timestamp",
            keep_last=0,
            do_not_delete_by_dag_id=[],  # Add specific DAG IDs to preserve if needed
            session=session,
        )


def cleanup_base_job(**kwargs: Any) -> None:
    """Clean up old Job/BaseJob entries from the metadata database."""
    max_date_str = kwargs["ti"].xcom_pull(key="max_date", task_ids="print_configuration")
    max_date = datetime.datetime.fromisoformat(max_date_str)
    
    with create_session() as session:
        cleanup_table(
            model_class=BaseJob,
            max_date=max_date,
            age_check_column="start_date",
            keep_last=0,
            session=session,
        )


@provide_session
def cleanup_sessions(session=None) -> None:
    """Clean up expired sessions from the session table."""
    if not ENABLE_DELETE:
        logger.info("ENABLE_DELETE is False, skipping session cleanup")
        return
    
    from airflow.models.session import Session as SessionModel
    
    # Delete expired sessions
    query = session.query(SessionModel).filter(SessionModel.expired == True)
    count = query.count()
    
    if count > 0:
        if PRINT_DELETES:
            logger.info(f"Would delete {count} expired sessions")
        
        query.delete(synchronize_session=False)
        session.commit()
        logger.info(f"Deleted {count} expired sessions")
    else:
        logger.info("No expired sessions to delete")


@provide_session
def analyze_query(session=None) -> None:
    """Run database analyze to update statistics after cleanup operations."""
    try:
        # For PostgreSQL
        session.execute("ANALYZE;")
        session.commit()
        logger.info("Database analyze completed successfully")
    except Exception as e:
        # For MySQL or other databases
        try:
            session.execute("ANALYZE TABLE dag_run, task_instance, log, xcom, sla_miss, dag, task_reschedule, task_fail, rendered_task_instance_fields, import_error, job;")
            session.commit()
            logger.info("Database analyze completed successfully")
        except Exception as e2:
            logger.warning(f"Could not run analyze command: {e2}")
            logger.info("Skipping database analyze")


with DAG(
    dag_id="nazzang49__gcp-tutorials__airflow_db_cleanup",
    dag_display_name="airflow_db_cleanup",
    start_date=datetime.datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["data_platform_maintenance", "database_cleanup"],
    default_args={
        "retries": 1,
        "retry_delay": datetime.timedelta(minutes=1),
    },
    description="Periodically clean out old metadata entries from various database tables to prevent excessive data accumulation in the metadata store.",
) as dag:
    
    print_configuration_task = PythonOperator(
        task_id="print_configuration",
        python_callable=print_configuration,
    )
    
    cleanup_dag_run_task = PythonOperator(
        task_id="cleanup_DagRun",
        python_callable=cleanup_dag_run,
    )
    
    cleanup_task_instance_task = PythonOperator(
        task_id="cleanup_TaskInstance",
        python_callable=cleanup_task_instance,
    )
    
    cleanup_log_task = PythonOperator(
        task_id="cleanup_Log",
        python_callable=cleanup_log,
    )
    
    cleanup_xcom_task = PythonOperator(
        task_id="cleanup_XCom",
        python_callable=cleanup_xcom,
    )
    
    cleanup_sla_miss_task = PythonOperator(
        task_id="cleanup_SlaMiss",
        python_callable=cleanup_sla_miss,
    )
    
    cleanup_dag_model_task = PythonOperator(
        task_id="cleanup_DagModel",
        python_callable=cleanup_dag_model,
    )
    
    cleanup_task_reschedule_task = PythonOperator(
        task_id="cleanup_TaskReschedule",
        python_callable=cleanup_task_reschedule,
    )
    
    cleanup_task_fail_task = PythonOperator(
        task_id="cleanup_TaskFail",
        python_callable=cleanup_task_fail,
    )
    
    cleanup_rendered_task_instance_fields_task = PythonOperator(
        task_id="cleanup_RenderedTaskInstanceFields",
        python_callable=cleanup_rendered_task_instance_fields,
    )
    
    cleanup_import_error_task = PythonOperator(
        task_id="cleanup_ImportError",
        python_callable=cleanup_import_error,
    )
    
    cleanup_base_job_task = PythonOperator(
        task_id="cleanup_BaseJob",
        python_callable=cleanup_base_job,
    )
    
    cleanup_sessions_task = PythonOperator(
        task_id="cleanup_sessions",
        python_callable=cleanup_sessions,
    )
    
    analyze_query_task = PythonOperator(
        task_id="analyze_query",
        python_callable=analyze_query,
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
    
    cleanup_sessions_task >> analyze_query_task
    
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
    ] >> analyze_query_task