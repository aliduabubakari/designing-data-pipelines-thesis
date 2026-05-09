from __future__ import annotations

import datetime
import logging
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.models.log import Log
from airflow.models.xcom import XCom
from airflow.models.slamiss import SlaMiss
from airflow.models.dag import DagModel
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.taskfail import TaskFail
from airflow.models.renderedtaskinstancefields import RenderedTaskInstanceFields
from airflow.models.importerror import ImportError
from airflow.models.job import BaseJob
from airflow.models.session import Session
from airflow.utils.session import provide_session
from airflow.utils.db import provide_session as db_provide_session
from sqlalchemy import func, and_, or_
from sqlalchemy.orm import Session as SASession

DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

logger = logging.getLogger(__name__)


def print_configuration_func(**kwargs: Any) -> dict[str, Any]:
    """Load and validate configuration parameters for the cleanup process."""
    from airflow.models.variable import Variable
    
    max_db_entry_age_in_days = Variable.get(
        "airflow_db_cleanup__max_db_entry_age_in_days",
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS,
        deserialize_json=True
    )
    
    max_date = datetime.datetime.now() - datetime.timedelta(days=max_db_entry_age_in_days)
    
    logger.info(f"Configuration loaded:")
    logger.info(f"  max_db_entry_age_in_days: {max_db_entry_age_in_days}")
    logger.info(f"  max_date: {max_date}")
    logger.info(f"  ENABLE_DELETE: {ENABLE_DELETE}")
    logger.info(f"  PRINT_DELETES: {PRINT_DELETES}")
    
    return {
        "max_date": max_date,
        "max_db_entry_age_in_days": max_db_entry_age_in_days,
        "ENABLE_DELETE": ENABLE_DELETE,
        "PRINT_DELETES": PRINT_DELETES
    }


def cleanup_table(
    airflow_db_model: Any,
    max_date: datetime.datetime,
    age_check_column: str = "execution_date",
    keep_last: int = 0,
    keep_last_filters: dict[str, Any] | None = None,
    keep_last_group_by: list[str] | None = None,
    do_not_delete_by_dag_id: list[str] | None = None,
    **kwargs: Any
) -> None:
    """Generic cleanup function for Airflow metadata tables."""
    if not ENABLE_DELETE:
        logger.info(f"ENABLE_DELETE is False, skipping cleanup for {airflow_db_model.__name__}")
        return
    
    session = kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")
    if not session:
        logger.error("Failed to get session from XCom")
        return
    
    max_date = session["max_date"]
    
    with db_provide_session() as db_session:
        query = db_session.query(airflow_db_model)
        
        # Apply age filter
        if hasattr(airflow_db_model, age_check_column):
            query = query.filter(getattr(airflow_db_model, age_check_column) < max_date)
        
        # Apply keep_last logic if specified
        if keep_last > 0 and keep_last_group_by:
            # Get the latest records to keep
            subquery = db_session.query(
                *[
                    getattr(airflow_db_model, col)
                    for col in keep_last_group_by
                ],
                func.row_number().over(
                    partition_by=[getattr(airflow_db_model, col) for col in keep_last_group_by],
                    order_by=getattr(airflow_db_model, age_check_column).desc()
                ).label('rn')
            ).subquery()
            
            latest_ids = [
                record[0] for record in
                db_session.query(airflow_db_model.id)
                .join(subquery, airflow_db_model.id == subquery.c.id)
                .filter(subquery.c.rn <= keep_last)
                .all()
            ]
            
            if latest_ids:
                query = query.filter(~airflow_db_model.id.in_(latest_ids))
        
        # Apply additional filters
        if keep_last_filters:
            for key, value in keep_last_filters.items():
                if hasattr(airflow_db_model, key):
                    query = query.filter(getattr(airflow_db_model, key) == value)
        
        # Exclude specific DAG IDs if specified
        if do_not_delete_by_dag_id and hasattr(airflow_db_model, "dag_id"):
            query = query.filter(~airflow_db_model.dag_id.in_(do_not_delete_by_dag_id))
        
        # Count records to be deleted
        count = query.count()
        
        if PRINT_DELETES:
            logger.info(f"Would delete {count} records from {airflow_db_model.__name__}")
        
        if count > 0 and ENABLE_DELETE:
            query.delete(synchronize_session=False)
            db_session.commit()
            logger.info(f"Deleted {count} records from {airflow_db_model.__name__}")


def cleanup_dag_run_func(**kwargs: Any) -> None:
    """Clean up old DagRun entries from the metadata database."""
    cleanup_table(
        airflow_db_model=DagRun,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=5,
        keep_last_group_by=["dag_id"],
        **kwargs
    )


def cleanup_task_instance_func(**kwargs: Any) -> None:
    """Clean up old TaskInstance entries from the metadata database."""
    cleanup_table(
        airflow_db_model=TaskInstance,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=5,
        keep_last_group_by=["dag_id", "task_id"],
        **kwargs
    )


def cleanup_log_func(**kwargs: Any) -> None:
    """Clean up old Log entries from the metadata database."""
    cleanup_table(
        airflow_db_model=Log,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=0,
        **kwargs
    )


def cleanup_xcom_func(**kwargs: Any) -> None:
    """Clean up old XCom entries from the metadata database."""
    cleanup_table(
        airflow_db_model=XCom,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=0,
        **kwargs
    )


def cleanup_sla_miss_func(**kwargs: Any) -> None:
    """Clean up old SlaMiss entries from the metadata database."""
    cleanup_table(
        airflow_db_model=SlaMiss,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=0,
        **kwargs
    )


def cleanup_dag_model_func(**kwargs: Any) -> None:
    """Clean up old DagModel entries from the metadata database."""
    cleanup_table(
        airflow_db_model=DagModel,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="last_parsed",
        keep_last=0,
        **kwargs
    )


def cleanup_task_reschedule_func(**kwargs: Any) -> None:
    """Clean up old TaskReschedule entries from the metadata database."""
    cleanup_table(
        airflow_db_model=TaskReschedule,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=0,
        **kwargs
    )


def cleanup_task_fail_func(**kwargs: Any) -> None:
    """Clean up old TaskFail entries from the metadata database."""
    cleanup_table(
        airflow_db_model=TaskFail,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=0,
        **kwargs
    )


def cleanup_rendered_task_instance_fields_func(**kwargs: Any) -> None:
    """Clean up old RenderedTaskInstanceFields entries from the metadata database."""
    cleanup_table(
        airflow_db_model=RenderedTaskInstanceFields,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="execution_date",
        keep_last=0,
        **kwargs
    )


def cleanup_import_error_func(**kwargs: Any) -> None:
    """Clean up old ImportError entries from the metadata database."""
    cleanup_table(
        airflow_db_model=ImportError,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="timestamp",
        keep_last=0,
        do_not_delete_by_dag_id=["airflow_db_cleanup"],
        **kwargs
    )


def cleanup_base_job_func(**kwargs: Any) -> None:
    """Clean up old Job/BaseJob entries from the metadata database."""
    cleanup_table(
        airflow_db_model=BaseJob,
        max_date=kwargs["ti"].xcom_pull(task_ids="print_configuration", key="return_value")["max_date"],
        age_check_column="start_date",
        keep_last=0,
        **kwargs
    )


def cleanup_sessions_func(**kwargs: Any) -> None:
    """Clean up expired sessions from the session table."""
    if not ENABLE_DELETE:
        logger.info("ENABLE_DELETE is False, skipping session cleanup")
        return
    
    with db_provide_session() as session:
        # Delete expired sessions
        expired_count = session.query(Session).filter(
            Session.expired == True
        ).delete(synchronize_session=False)
        
        session.commit()
        logger.info(f"Deleted {expired_count} expired sessions")


def analyze_query_func(**kwargs: Any) -> None:
    """Run database analyze to update statistics after cleanup operations."""
    from airflow.settings import engine
    
    if engine.dialect.name == "postgresql":
        with engine.connect() as conn:
            conn.execute("ANALYZE")
            logger.info("Database analyze completed")
    elif engine.dialect.name == "mysql":
        with engine.connect() as conn:
            conn.execute("ANALYZE TABLE")
            logger.info("Database analyze completed")
    else:
        logger.info(f"Analyze not supported for dialect {engine.dialect.name}")


with DAG(
    dag_id="nazzang49__gcp-tutorials__airflow_db_cleanup",
    dag_display_name="airflow_db_cleanup",
    start_date=datetime.datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["data_platform_maintenance"],
    default_args={
        "retries": 1,
        "retry_delay": datetime.timedelta(minutes=1),
    },
    description="Periodically clean out old metadata entries from various database tables to prevent excessive data accumulation in the metadata store.",
) as dag:
    
    print_configuration = PythonOperator(
        task_id="print_configuration",
        python_callable=print_configuration_func,
    )
    
    cleanup_DagRun = PythonOperator(
        task_id="cleanup_DagRun",
        python_callable=cleanup_dag_run_func,
    )
    
    cleanup_TaskInstance = PythonOperator(
        task_id="cleanup_TaskInstance",
        python_callable=cleanup_task_instance_func,
    )
    
    cleanup_Log = PythonOperator(
        task_id="cleanup_Log",
        python_callable=cleanup_log_func,
    )
    
    cleanup_XCom = PythonOperator(
        task_id="cleanup_XCom",
        python_callable=cleanup_xcom_func,
    )
    
    cleanup_SlaMiss = PythonOperator(
        task_id="cleanup_SlaMiss",
        python_callable=cleanup_sla_miss_func,
    )
    
    cleanup_DagModel = PythonOperator(
        task_id="cleanup_DagModel",
        python_callable=cleanup_dag_model_func,
    )
    
    cleanup_TaskReschedule = PythonOperator(
        task_id="cleanup_TaskReschedule",
        python_callable=cleanup_task_reschedule_func,
    )
    
    cleanup_TaskFail = PythonOperator(
        task_id="cleanup_TaskFail",
        python_callable=cleanup_task_fail_func,
    )
    
    cleanup_RenderedTaskInstanceFields = PythonOperator(
        task_id="cleanup_RenderedTaskInstanceFields",
        python_callable=cleanup_rendered_task_instance_fields_func,
    )
    
    cleanup_ImportError = PythonOperator(
        task_id="cleanup_ImportError",
        python_callable=cleanup_import_error_func,
    )
    
    cleanup_BaseJob = PythonOperator(
        task_id="cleanup_BaseJob",
        python_callable=cleanup_base_job_func,
    )
    
    cleanup_sessions = PythonOperator(
        task_id="cleanup_sessions",
        python_callable=cleanup_sessions_func,
    )
    
    analyze_query = PythonOperator(
        task_id="analyze_query",
        python_callable=analyze_query_func,
    )
    
    # Set up dependencies
    print_configuration >> [
        cleanup_DagRun,
        cleanup_TaskInstance,
        cleanup_Log,
        cleanup_XCom,
        cleanup_SlaMiss,
        cleanup_DagModel,
        cleanup_TaskReschedule,
        cleanup_TaskFail,
        cleanup_RenderedTaskInstanceFields,
        cleanup_ImportError,
        cleanup_BaseJob,
        cleanup_sessions,
    ]
    
    [
        cleanup_DagRun,
        cleanup_TaskInstance,
        cleanup_Log,
        cleanup_XCom,
        cleanup_SlaMiss,
        cleanup_DagModel,
        cleanup_TaskReschedule,
        cleanup_TaskFail,
        cleanup_RenderedTaskInstanceFields,
        cleanup_ImportError,
        cleanup_BaseJob,
        cleanup_sessions,
    ] >> analyze_query