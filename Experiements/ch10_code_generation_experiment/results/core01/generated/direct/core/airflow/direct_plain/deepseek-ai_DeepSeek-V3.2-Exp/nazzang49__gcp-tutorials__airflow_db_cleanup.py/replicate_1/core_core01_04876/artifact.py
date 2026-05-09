import datetime
import logging
from typing import Any, Dict, List, Optional

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.session import provide_session
from sqlalchemy import and_, func, text
from sqlalchemy.orm import Session

# Default configuration
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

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
    tags=["maintenance", "database", "cleanup"],
)


def get_max_date(**context) -> datetime.datetime:
    """Load and validate configuration parameters for the cleanup process."""
    try:
        max_age_days = Variable.get(
            "airflow_db_cleanup__max_db_entry_age_in_days",
            default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS,
        )
        max_age_days = int(max_age_days)
    except Exception:
        max_age_days = DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS

    max_date = datetime.datetime.utcnow() - datetime.timedelta(days=max_age_days)
    logging.info(f"Max date for cleanup: {max_date}")
    logging.info(f"ENABLE_DELETE: {ENABLE_DELETE}")
    logging.info(f"PRINT_DELETES: {PRINT_DELETES}")
    logging.info(f"MAX_DB_ENTRY_AGE_IN_DAYS: {max_age_days}")

    context["ti"].xcom_push(key="max_date", value=max_date.isoformat())
    return max_date


def cleanup_table(
    table_name: str,
    age_check_column: str,
    keep_last: Optional[int] = None,
    keep_last_filters: Optional[Dict[str, Any]] = None,
    keep_last_group_by: Optional[List[str]] = None,
    do_not_delete_by_dag_id: Optional[List[str]] = None,
    **context,
) -> int:
    """Generic function to clean up old entries from a database table."""
    @provide_session
    def execute_cleanup(session: Session = None) -> int:
        max_date_str = context["ti"].xcom_pull(
            key="max_date", task_ids="print_configuration"
        )
        max_date = datetime.datetime.fromisoformat(max_date_str)

        # Import table models dynamically
        from airflow.models.dagrun import DagRun
        from airflow.models.taskinstance import TaskInstance
        from airflow.models.log import Log
        from airflow.models.xcom import XCom
        from airflow.models.slamiss import SlaMiss
        from airflow.models.dag import DagModel
        from airflow.models.taskreschedule import TaskReschedule
        from airflow.models.taskfail import TaskFail
        from airflow.models.renderedtifields import RenderedTaskInstanceFields
        from airflow.models.importerror import ImportError
        from airflow.jobs.basejob import BaseJob

        table_map = {
            "dag_run": DagRun,
            "task_instance": TaskInstance,
            "log": Log,
            "xcom": XCom,
            "sla_miss": SlaMiss,
            "dag": DagModel,
            "task_reschedule": TaskReschedule,
            "task_fail": TaskFail,
            "rendered_task_instance_fields": RenderedTaskInstanceFields,
            "import_error": ImportError,
            "job": BaseJob,
        }

        if table_name not in table_map:
            raise ValueError(f"Unknown table: {table_name}")

        model = table_map[table_name]
        deleted_count = 0

        # Build base query
        query = session.query(model).filter(getattr(model, age_check_column) < max_date)

        # Apply do_not_delete_by_dag_id filter if specified
        if do_not_delete_by_dag_id and hasattr(model, "dag_id"):
            query = query.filter(model.dag_id.notin_(do_not_delete_by_dag_id))

        # Keep last N entries logic
        if keep_last:
            subquery = session.query(model)
            if keep_last_filters:
                for key, value in keep_last_filters.items():
                    subquery = subquery.filter(getattr(model, key) == value)

            if keep_last_group_by:
                # Use window function to rank by age_check_column
                from sqlalchemy import over
                from sqlalchemy.sql import func as sql_func

                row_number = (
                    sql_func.row_number()
                    .over(
                        partition_by=[getattr(model, col) for col in keep_last_group_by],
                        order_by=getattr(model, age_check_column).desc(),
                    )
                    .label("rn")
                )
                subquery = subquery.add_column(row_number).subquery()
                to_delete = (
                    session.query(model)
                    .join(
                        subquery,
                        and_(
                            *[
                                getattr(model, col)
                                == getattr(subquery.c, col)
                                for col in keep_last_group_by
                            ]
                        ),
                    )
                    .filter(subquery.c.rn > keep_last)
                )
            else:
                # Simple keep last N without grouping
                latest_ids = (
                    subquery.order_by(getattr(model, age_check_column).desc())
                    .limit(keep_last)
                    .with_entities(model.id)
                    .all()
                )
                latest_ids = [id[0] for id in latest_ids]
                to_delete = query.filter(model.id.notin_(latest_ids))
        else:
            to_delete = query

        # Count records to be deleted
        count_query = to_delete.statement.with_only_columns([func.count()]).order_by(None)
        total_to_delete = session.execute(count_query).scalar()

        if PRINT_DELETES:
            logging.info(f"Would delete {total_to_delete} records from {table_name}")
        else:
            logging.info(f"Deleting {total_to_delete} records from {table_name}")

        if ENABLE_DELETE:
            deleted_count = to_delete.delete(synchronize_session=False)
            session.commit()
            logging.info(f"Deleted {deleted_count} records from {table_name}")
        else:
            logging.info(f"DRY RUN: Would delete {total_to_delete} records from {table_name}")
            deleted_count = total_to_delete

        return deleted_count

    return execute_cleanup()


def cleanup_sessions(**context) -> int:
    """Clean up expired sessions from the session table."""
    @provide_session
    def execute_cleanup(session: Session = None) -> int:
        from airflow.models.session import Session as SessionModel

        expired_sessions = session.query(SessionModel).filter(
            SessionModel.expiry < datetime.datetime.utcnow()
        )

        count_query = expired_sessions.statement.with_only_columns([func.count()]).order_by(None)
        total_to_delete = session.execute(count_query).scalar()

        logging.info(f"Found {total_to_delete} expired sessions")

        if ENABLE_DELETE:
            deleted_count = expired_sessions.delete(synchronize_session=False)
            session.commit()
            logging.info(f"Deleted {deleted_count} expired sessions")
            return deleted_count
        else:
            logging.info(f"DRY RUN: Would delete {total_to_delete} expired sessions")
            return total_to_delete

    return execute_cleanup()


def analyze_query(**context) -> str:
    """Run database analyze to update statistics after cleanup operations."""
    @provide_session
    def execute_analyze(session: Session = None) -> str:
        # Get list of tables that were cleaned up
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

        results = []
        for table in tables:
            try:
                # Use appropriate SQL for the database backend
                session.execute(text(f"ANALYZE {table}"))
                session.commit()
                results.append(f"Analyzed table: {table}")
                logging.info(f"Analyzed table: {table}")
            except Exception as e:
                logging.warning(f"Failed to analyze table {table}: {e}")
                results.append(f"Failed to analyze table {table}: {e}")

        return "\n".join(results)

    return execute_analyze()


# Create tasks
print_configuration_task = PythonOperator(
    task_id="print_configuration",
    python_callable=get_max_date,
    dag=dag,
)

cleanup_dagrun_task = PythonOperator(
    task_id="cleanup_DagRun",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "dag_run",
        "age_check_column": "execution_date",
        "keep_last": 100,
        "keep_last_filters": {"state": "success"},
        "keep_last_group_by": ["dag_id"],
    },
    dag=dag,
)

cleanup_taskinstance_task = PythonOperator(
    task_id="cleanup_TaskInstance",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "task_instance",
        "age_check_column": "execution_date",
        "keep_last": 100,
    },
    dag=dag,
)

cleanup_log_task = PythonOperator(
    task_id="cleanup_Log",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "log",
        "age_check_column": "dttm",
        "keep_last": 1000,
    },
    dag=dag,
)

cleanup_xcom_task = PythonOperator(
    task_id="cleanup_XCom",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "xcom",
        "age_check_column": "timestamp",
        "keep_last": 1000,
    },
    dag=dag,
)

cleanup_slamiss_task = PythonOperator(
    task_id="cleanup_SlaMiss",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "sla_miss",
        "age_check_column": "timestamp",
        "keep_last": 100,
    },
    dag=dag,
)

cleanup_dagmodel_task = PythonOperator(
    task_id="cleanup_DagModel",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "dag",
        "age_check_column": "last_parsed",
        "keep_last": None,
    },
    dag=dag,
)

cleanup_taskreschedule_task = PythonOperator(
    task_id="cleanup_TaskReschedule",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "task_reschedule",
        "age_check_column": "end_date",
        "keep_last": 100,
    },
    dag=dag,
)

cleanup_taskfail_task = PythonOperator(
    task_id="cleanup_TaskFail",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "task_fail",
        "age_check_column": "end_date",
        "keep_last": 100,
    },
    dag=dag,
)

cleanup_renderedtaskinstancefields_task = PythonOperator(
    task_id="cleanup_RenderedTaskInstanceFields",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "rendered_task_instance_fields",
        "age_check_column": "rendered_fields",
        "keep_last": 100,
    },
    dag=dag,
)

cleanup_importerror_task = PythonOperator(
    task_id="cleanup_ImportError",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "import_error",
        "age_check_column": "timestamp",
        "keep_last": 50,
        "do_not_delete_by_dag_id": ["example_dag"],
    },
    dag=dag,
)

cleanup_basejob_task = PythonOperator(
    task_id="cleanup_BaseJob",
    python_callable=cleanup_table,
    op_kwargs={
        "table_name": "job",
        "age_check_column": "latest_heartbeat",
        "keep_last": 100,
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
]

print_configuration_task >> cleanup_sessions_task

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