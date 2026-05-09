"""
Airflow DB Cleanup DAG

Periodically clean out old metadata entries from various database tables
to prevent excessive data accumulation in the metadata store.
Originally forked from teamclairvoyant repository.
"""

from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.utils.session import create_session
from airflow.models import Variable

# Configuration constants
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


def print_configuration(**context):
    """Load and validate configuration parameters for the cleanup process."""
    max_db_entry_age_in_days = int(Variable.get(
        'airflow_db_cleanup__max_db_entry_age_in_days',
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    ))

    max_date = datetime.now() - timedelta(days=max_db_entry_age_in_days)

    logging.info("Configuration loaded:")
    logging.info(f"  max_db_entry_age_in_days: {max_db_entry_age_in_days}")
    logging.info(f"  max_date: {max_date}")
    logging.info(f"  enable_delete: {ENABLE_DELETE}")
    logging.info(f"  print_deletes: {PRINT_DELETES}")

    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())

    return max_date.isoformat()


def get_max_date_from_xcom(context):
    """Retrieve max_date from XCom."""
    max_date_str = context['ti'].xcom_pull(
        task_ids='print_configuration',
        key='max_date'
    )
    return datetime.fromisoformat(max_date_str)


def cleanup_table_records(
    model_class,
    age_check_column,
    max_date,
    keep_last=False,
    keep_last_filters=None,
    keep_last_group_by=None,
    do_not_delete_by_dag_id=False
):
    """
    Generic function to clean up records from a database table.

    Args:
        model_class: SQLAlchemy model class
        age_check_column: Column name to check for age
        max_date: Maximum date for records to keep
        keep_last: Whether to keep the last record per group
        keep_last_filters: Additional filters for keep_last
        keep_last_group_by: Column to group by for keep_last
        do_not_delete_by_dag_id: Whether to skip deletion by dag_id

    Returns:
        Number of records deleted
    """
    with create_session() as session:
        if age_check_column and hasattr(model_class, age_check_column):
            column = getattr(model_class, age_check_column)
            query = session.query(model_class).filter(column < max_date)
        else:
            query = session.query(model_class)

        count = query.count()

        if PRINT_DELETES:
            table_name = getattr(model_class, '__tablename__', str(model_class))
            logging.info(f"Found {count} records to delete from {table_name}")

        if ENABLE_DELETE:
            query.delete(synchronize_session=False)
            session.commit()
            table_name = getattr(model_class, '__tablename__', str(model_class))
            logging.info(f"Deleted {count} records from {table_name}")
        else:
            table_name = getattr(model_class, '__tablename__', str(model_class))
            logging.info(f"Would delete {count} records from {table_name} (delete disabled)")

        return count


def cleanup_dag_run(**context):
    """Clean up old DagRun entries from the metadata database."""
    from airflow.models import DagRun
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=DagRun,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True,
        keep_last_group_by='dag_id'
    )


def cleanup_task_instance(**context):
    """Clean up old TaskInstance entries from the metadata database."""
    from airflow.models import TaskInstance
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=TaskInstance,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_log(**context):
    """Clean up old Log entries from the metadata database."""
    try:
        from airflow.models import Log
    except ImportError:
        logging.info("Log model not available in this Airflow version")
        return 0
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=Log,
        age_check_column='dttm',
        max_date=max_date,
        keep_last=False
    )


def cleanup_xcom(**context):
    """Clean up old XCom entries from the metadata database."""
    from airflow.models import XCom
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=XCom,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False
    )


def cleanup_sla_miss(**context):
    """Clean up old SlaMiss entries from the metadata database."""
    from airflow.models import SlaMiss
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=SlaMiss,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False
    )


def cleanup_dag_model(**context):
    """Clean up old DagModel entries from the metadata database."""
    from airflow.models import DagModel
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=DagModel,
        age_check_column='last_scheduler_run',
        max_date=max_date,
        keep_last=False
    )


def cleanup_task_reschedule(**context):
    """Clean up old TaskReschedule entries from the metadata database."""
    from airflow.models import TaskReschedule
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=TaskReschedule,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False
    )


def cleanup_task_fail(**context):
    """Clean up old TaskFail entries from the metadata database."""
    from airflow.models import TaskFail
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=TaskFail,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False
    )


def cleanup_rendered_task_instance_fields(**context):
    """Clean up old RenderedTaskInstanceFields entries from the metadata database."""
    try:
        from airflow.models import RenderedTaskInstanceFields
    except ImportError:
        logging.info("RenderedTaskInstanceFields model not available in this Airflow version")
        return 0
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=RenderedTaskInstanceFields,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False
    )


def cleanup_import_error(**context):
    """Clean up old ImportError entries from the metadata database."""
    from airflow.models import ImportError as AirflowImportError
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=AirflowImportError,
        age_check_column='timestamp',
        max_date=max_date,
        keep_last=False,
        do_not_delete_by_dag_id=True
    )


def cleanup_base_job(**context):
    """Clean up old Job/BaseJob entries from the metadata database."""
    try:
        from airflow.jobs.base_job import BaseJob
    except ImportError:
        logging.info("BaseJob model not available in this Airflow version")
        return 0
    max_date = get_max_date_from_xcom(context)
    return cleanup_table_records(
        model_class=BaseJob,
        age_check_column='start_date',
        max_date=max_date,
        keep_last=False
    )


def cleanup_sessions(**context):
    """Clean up expired sessions from the session table."""
    from sqlalchemy import text

    with create_session() as session:
        try:
            result = session.execute(
                text("DELETE FROM session WHERE expiry < :now"),
                {'now': datetime.now()}
            )
            session.commit()
            count = result.rowcount
            logging.info(f"Deleted {count} expired sessions")
            return count
        except Exception as e:
            logging.warning(f"Could not clean up sessions: {e}")
            return 0


def analyze_query(**context):
    """Run database analyze to update statistics after cleanup operations."""
    from sqlalchemy import text

    tables = [
        'dag_run', 'task_instance', 'log', 'xcom',
        'sla_miss', 'dag', 'task_reschedule', 'task_fail',
        'rendered_task_instance_fields', 'import_error', 'job', 'session'
    ]

    with create_session() as session:
        for table in tables:
            try:
                session.execute(text(f"ANALYZE {table}"))
            except Exception as e:
                logging.warning(f"Could not analyze table {table}: {e}")
        try:
            session.commit()
        except Exception:
            pass
        logging.info("Database analysis completed")

    return True


# Define the DAG
with DAG(
    dag_id='airflow_db_cleanup',
    default_args=default_args,
    description='Periodically clean out old metadata entries from various database tables',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['maintenance', 'database', 'cleanup'],
) as dag:

    # Task definitions
    print_config_task = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    cleanup_dag_run_task = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=cleanup_dag_run,
    )

    cleanup_task_instance_task = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=cleanup_task_instance,
    )

    cleanup_log_task = PythonOperator(
        task_id='cleanup_Log',
        python_callable=cleanup_log,
    )

    cleanup_xcom_task = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=cleanup_xcom,
    )

    cleanup_sla_miss_task = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=cleanup_sla_miss,
    )

    cleanup_dag_model_task = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=cleanup_dag_model,
    )

    cleanup_task_reschedule_task = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=cleanup_task_reschedule,
    )

    cleanup_task_fail_task = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=cleanup_task_fail,
    )

    cleanup_rendered_task_instance_fields_task = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=cleanup_rendered_task_instance_fields,
    )

    cleanup_import_error_task = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_import_error,
    )

    cleanup_base_job_task = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=cleanup_base_job,
    )

    cleanup_sessions_task = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )

    analyze_query_task = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    # Define dependencies - fan out from print_configuration to 11 cleanup tasks
    print_config_task >> [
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

    # All cleanup tasks (including cleanup_sessions) fan in to analyze_query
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