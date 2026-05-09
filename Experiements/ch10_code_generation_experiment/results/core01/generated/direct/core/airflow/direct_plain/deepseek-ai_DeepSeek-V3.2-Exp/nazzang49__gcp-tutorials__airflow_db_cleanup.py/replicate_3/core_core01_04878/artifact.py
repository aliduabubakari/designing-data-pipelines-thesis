import datetime
import logging
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.session import provide_session
from sqlalchemy import and_, func, text
from sqlalchemy.orm import Session

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=1),
}

dag = DAG(
    dag_id="airflow_db_cleanup",
    default_args=default_args,
    description="Periodically clean out old metadata entries from various database tables",
    schedule_interval="@daily",
    start_date=datetime.datetime(2023, 1, 1),
    catchup=False,
    tags=["data_platform_maintenance", "maintenance"],
)

# Configuration parameters
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False


def print_configuration(**kwargs) -> Dict[str, Any]:
    """
    Load and validate configuration parameters for the cleanup process.
    """
    from airflow.models.variable import Variable

    try:
        max_age_days = Variable.get(
            "airflow_db_cleanup__max_db_entry_age_in_days",
            default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS,
        )
        max_age_days = int(max_age_days)
    except Exception:
        max_age_days = DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS

    max_date = datetime.datetime.utcnow() - datetime.timedelta(days=max_age_days)

    logging.info(f"Configuration loaded:")
    logging.info(f"  Max DB entry age in days: {max_age_days}")
    logging.info(f"  Max date (older than): {max_date}")
    logging.info(f"  Enable delete: {ENABLE_DELETE}")
    logging.info(f"  Print deletes: {PRINT_DELETES}")

    kwargs["ti"].xcom_push(key="max_date", value=max_date.isoformat())
    return {"max_date": max_date.isoformat(), "max_age_days": max_age_days}


def cleanup_table(
    table_name: str,
    age_check_column: str,
    max_date_str: str,
    keep_last: bool = False,
    keep_last_filters: Dict[str, Any] = None,
    keep_last_group_by: str = None,
    do_not_delete_by_dag_id: bool = False,
    **kwargs,
) -> int:
    """
    Generic function to clean up old entries from a database table.
    """
    @provide_session
    def _cleanup(session: Session = None) -> int:
        from airflow.models.base import Base

        max_date = datetime.datetime.fromisoformat(max_date_str)
        deleted_count = 0

        # Get the SQLAlchemy model class
        model_class = None
        for model in Base._decl_class_registry.values():
            if hasattr(model, "__tablename__") and model.__tablename__ == table_name:
                model_class = model
                break

        if model_class is None:
            logging.error(f"Table {table_name} not found in Airflow models")
            return 0

        # Build the base query
        query = session.query(model_class)

        # Apply age filter
        age_column = getattr(model_class, age_check_column, None)
        if age_column is None:
            logging.error(f"Column {age_check_column} not found in {table_name}")
            return 0

        query = query.filter(age_column < max_date)

        # Apply additional filters for keep_last logic
        if keep_last and keep_last_filters:
            for column_name, column_value in keep_last_filters.items():
                column = getattr(model_class, column_name, None)
                if column is not None:
                    query = query.filter(column == column_value)

        # Apply do_not_delete_by_dag_id filter for ImportError table
        if do_not_delete_by_dag_id and hasattr(model_class, "dag_id"):
            query = query.filter(model_class.dag_id.isnot(None))

        if ENABLE_DELETE:
            # Get count before deletion for logging
            count_before = query.count()

            if PRINT_DELETES:
                # Log some sample records that will be deleted
                sample_records = query.limit(5).all()
                for record in sample_records:
                    logging.info(f"Will delete from {table_name}: {record}")

            # Perform deletion
            deleted_count = query.delete(synchronize_session=False)
            session.commit()
            logging.info(
                f"Deleted {deleted_count} records from {table_name} "
                f"(older than {max_date})"
            )
        else:
            count_before = query.count()
            logging.info(
                f"DRY RUN: Would delete {count_before} records from {table_name} "
                f"(older than {max_date})"
            )
            deleted_count = count_before

        return deleted_count

    return _cleanup()


def cleanup_sessions(**kwargs) -> int:
    """
    Clean up expired sessions from the session table.
    """
    @provide_session
    def _cleanup(session: Session = None) -> int:
        from airflow.models.base import Base

        # Find the session model
        session_model = None
        for model in Base._decl_class_registry.values():
            if hasattr(model, "__tablename__") and model.__tablename__ == "session":
                session_model = model
                break

        if session_model is None:
            logging.error("Session table not found in Airflow models")
            return 0

        # Delete expired sessions
        now = datetime.datetime.utcnow()
        query = session.query(session_model)

        # Assuming there's an expiration column - adjust based on actual schema
        if hasattr(session_model, "expiry"):
            deleted_count = query.filter(session_model.expiry < now).delete(
                synchronize_session=False
            )
        else:
            # Fallback: delete sessions older than 30 days
            cutoff_date = now - datetime.timedelta(days=30)
            if hasattr(session_model, "created_at"):
                deleted_count = query.filter(session_model.created_at < cutoff_date).delete(
                    synchronize_session=False
                )
            else:
                logging.warning("No expiration column found in session table")
                deleted_count = 0

        session.commit()
        logging.info(f"Cleaned up {deleted_count} expired sessions")
        return deleted_count

    return _cleanup()


def analyze_query(**kwargs) -> None:
    """
    Run database analyze to update statistics after cleanup operations.
    """
    @provide_session
    def _analyze(session: Session = None) -> None:
        # List of tables to analyze
        tables = [
            "dag_run",
            "task_instance",
            "log",
            "xcom",
            "sla_miss",
            "dag",
            "task_reschedule",
            "task_fail",
            "rendered_task_instance_fields",
            "import_error",
            "job",
            "session",
        ]

        for table in tables:
            try:
                # Use SQLAlchemy text() for raw SQL
                session.execute(text(f"ANALYZE {table}"))
                logging.info(f"Analyzed table: {table}")
            except Exception as e:
                logging.warning(f"Failed to analyze table {table}: {e}")

        session.commit()

    return _analyze()


# Task definitions
print_configuration_task = PythonOperator(
    task_id="print_configuration",
    python_callable=print_configuration,
    dag=dag,
)

# Cleanup tasks for each table
cleanup_dagrun_task = PythonOperator(
    task_id="cleanup_DagRun",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "dag_run",
        "age_check_column": "execution_date",
        "keep_last": True,
        "keep_last_filters": {"state": "running"},
        "keep_last_group_by": "dag_id",
    },
    dag=dag,
)

cleanup_taskinstance_task = PythonOperator(
    task_id="cleanup_TaskInstance",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "task_instance",
        "age_check_column": "execution_date",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_log_task = PythonOperator(
    task_id="cleanup_Log",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "log",
        "age_check_column": "dttm",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_xcom_task = PythonOperator(
    task_id="cleanup_XCom",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "xcom",
        "age_check_column": "execution_date",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_slamiss_task = PythonOperator(
    task_id="cleanup_SlaMiss",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "sla_miss",
        "age_check_column": "execution_date",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_dagmodel_task = PythonOperator(
    task_id="cleanup_DagModel",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "dag",
        "age_check_column": "last_parsed_time",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_taskreschedule_task = PythonOperator(
    task_id="cleanup_TaskReschedule",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "task_reschedule",
        "age_check_column": "execution_date",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_taskfail_task = PythonOperator(
    task_id="cleanup_TaskFail",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "task_fail",
        "age_check_column": "execution_date",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_renderedtaskinstancefields_task = PythonOperator(
    task_id="cleanup_RenderedTaskInstanceFields",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "rendered_task_instance_fields",
        "age_check_column": "execution_date",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_importerror_task = PythonOperator(
    task_id="cleanup_ImportError",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "import_error",
        "age_check_column": "timestamp",
        "keep_last": False,
        "do_not_delete_by_dag_id": True,
    },
    dag=dag,
)

cleanup_basejob_task = PythonOperator(
    task_id="cleanup_BaseJob",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "job",
        "age_check_column": "latest_heartbeat",
        "keep_last": False,
    },
    dag=dag,
)

cleanup_sessions_task = PythonOperator(
    task_id="cleanup_sessions",
    python_callable=cleanup_sessions,
    dag=dag,
)

analyze_query_task = PythonOperator(
    task_id="analyze_query",
    python_callable=analyze_query,
    dag=dag,
)

# Set up dependencies
print_configuration_task >> [
    cleanup_dagrun_task,
    cleanup_taskinstance_task,
    cleanup_log_task,
    cleanup_xcom_task,
    cleanup_slamiss_task,
    cleanup_dagmodel_task,
    cleanup_taskreschedule_task,
    cleanup_taskfail_task,
    cleanup_renderedtaskinstancefields_task,
    cleanup_importerror_task,
    cleanup_basejob_task,
    cleanup_sessions_task,
]

[
    cleanup_dagrun_task,
    cleanup_taskinstance_task,
    cleanup_log_task,
    cleanup_xcom_task,
    cleanup_slamiss_task,
    cleanup_dagmodel_task,
    cleanup_taskreschedule_task,
    cleanup_taskfail_task,
    cleanup_renderedtaskinstancefields_task,
    cleanup_importerror_task,
    cleanup_basejob_task,
    cleanup_sessions_task,
] >> analyze_query_task