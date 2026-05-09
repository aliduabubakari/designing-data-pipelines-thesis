"""
Airflow DAG for database cleanup.
Periodically clean out old metadata entries from various database tables.
Originally forked from teamclairvoyant repository.
"""

from datetime import datetime, timedelta
import logging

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
from airflow.models.importerror import ImportError as AirflowImportError
from airflow.jobs.base_job import BaseJob
from airflow.utils.session import create_session
from airflow.models import Variable
from sqlalchemy import text

# Configuration constants
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


def print_configuration(**context):
    """Load and validate configuration parameters for the cleanup process."""
    max_db_entry_age_in_days = Variable.get(
        'airflow_db_cleanup__max_db_entry_age_in_days',
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    )

    max_date = datetime.now() - timedelta(days=int(max_db_entry_age_in_days))

    logging.info("Configuration loaded:")
    logging.info(f"  max_db_entry_age_in_days: {max_db_entry_age_in_days}")
    logging.info(f"  max_date: {max_date}")
    logging.info(f"  ENABLE_DELETE: {ENABLE_DELETE}")
    logging.info(f"  PRINT_DELETES: {PRINT_DELETES}")

    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())

    return max_date.isoformat()


def cleanup_table(airflow_db_model, age_check_column, **context):
    """Generic cleanup function for database tables."""
    max_date_str = context['ti'].xcom_pull(
        task_ids='print_configuration', key='max_date'
    )
    max_date = datetime.fromisoformat(max_date_str)

    with create_session() as session:
        query = session.query(airflow_db_model)

        if age_check_column and hasattr(airflow_db_model, age_check_column):
            query = query.filter(
                getattr(airflow_db_model, age_check_column) < max_date
            )

        count = query.count()

        if PRINT_DELETES:
            logging.info(
                f"Found {count} records to delete in "
                f"{airflow_db_model.__tablename__}"
            )

        if ENABLE_DELETE:
            deleted = query.delete(synchronize_session='fetch')
            session.commit()
            logging.info(
                f"Deleted {deleted} records from "
                f"{airflow_db_model.__tablename__}"
            )
        else:
            logging.info(
                f"Would delete {count} records from "
                f"{airflow_db_model.__tablename__} (dry run)"
            )

    return count


def cleanup_DagRun(**context):
    """Clean up old DagRun entries from the metadata database."""
    return cleanup_table(DagRun, 'execution_date', **context)


def cleanup_TaskInstance(**context):
    """Clean up old TaskInstance entries from the metadata database."""
    return cleanup_table(TaskInstance, 'execution_date', **context)


def cleanup_Log(**context):
    """Clean up old Log entries from the metadata database."""
    return cleanup_table(Log, 'dttm', **context)


def cleanup_XCom(**context):
    """Clean up old XCom entries from the metadata database."""
    return cleanup_table(XCom, 'execution_date', **context)


def cleanup_SlaMiss(**context):
    """Clean up old SlaMiss entries from the metadata database."""
    return cleanup_table(SlaMiss, 'execution_date', **context)


def cleanup_DagModel(**context):
    """Clean up old DagModel entries from the metadata database."""
    return cleanup_table(DagModel, 'last_pickled', **context)


def cleanup_TaskReschedule(**context):
    """Clean up old TaskReschedule entries from the metadata database."""
    return cleanup_table(TaskReschedule, 'execution_date', **context)


def cleanup_TaskFail(**context):
    """Clean up old TaskFail entries from the metadata database."""
    return cleanup_table(TaskFail, 'execution_date', **context)


def cleanup_RenderedTaskInstanceFields(**context):
    """Clean up old RenderedTaskInstanceFields entries from metadata database."""
    return cleanup_table(RenderedTaskInstanceFields, 'execution_date', **context)


def cleanup_ImportError(**context):
    """Clean up old ImportError entries from the metadata database."""
    return cleanup_table(AirflowImportError, 'timestamp', **context)


def cleanup_BaseJob(**context):
    """Clean up old Job/BaseJob entries from the metadata database."""
    return cleanup_table(BaseJob, 'latest_heartbeat', **context)


def cleanup_sessions(**context):
    """Clean up expired sessions from the session table."""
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
    with create_session() as session:
        try:
            session.execute(text("VACUUM ANALYZE"))
            session.commit()
            logging.info("VACUUM ANALYZE completed successfully")
        except Exception as e:
            logging.warning(f"Could not run VACUUM ANALYZE: {e}")
            try:
                session.execute(text("ANALYZE"))
                session.commit()
                logging.info("ANALYZE completed successfully")
            except Exception as e2:
                logging.warning(f"Could not run ANALYZE: {e2}")


with DAG(
    dag_id='airflow_db_cleanup',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['maintenance', 'database', 'cleanup'],
) as dag:

    print_configuration_task = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    cleanup_DagRun_task = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=cleanup_DagRun,
    )

    cleanup_TaskInstance_task = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=cleanup_TaskInstance,
    )

    cleanup_Log_task = PythonOperator(
        task_id='cleanup_Log',
        python_callable=cleanup_Log,
    )

    cleanup_XCom_task = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=cleanup_XCom,
    )

    cleanup_SlaMiss_task = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=cleanup_SlaMiss,
    )

    cleanup_DagModel_task = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=cleanup_DagModel,
    )

    cleanup_TaskReschedule_task = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=cleanup_TaskReschedule,
    )

    cleanup_TaskFail_task = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=cleanup_TaskFail,
    )

    cleanup_RenderedTaskInstanceFields_task = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=cleanup_RenderedTaskInstanceFields,
    )

    cleanup_ImportError_task = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_ImportError,
    )

    cleanup_BaseJob_task = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=cleanup_BaseJob,
    )

    cleanup_sessions_task = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )

    analyze_query_task = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    # Fan-out from print_configuration to cleanup tasks (except cleanup_sessions)
    print_configuration_task >> [
        cleanup_DagRun_task,
        cleanup_TaskInstance_task,
        cleanup_Log_task,
        cleanup_XCom_task,
        cleanup_SlaMiss_task,
        cleanup_DagModel_task,
        cleanup_TaskReschedule_task,
        cleanup_TaskFail_task,
        cleanup_RenderedTaskInstanceFields_task,
        cleanup_ImportError_task,
        cleanup_BaseJob_task,
    ]

    # Fan-in: all cleanup tasks converge to analyze_query
    [
        cleanup_DagRun_task,
        cleanup_TaskInstance_task,
        cleanup_Log_task,
        cleanup_XCom_task,
        cleanup_SlaMiss_task,
        cleanup_DagModel_task,
        cleanup_TaskReschedule_task,
        cleanup_TaskFail_task,
        cleanup_RenderedTaskInstanceFields_task,
        cleanup_ImportError_task,
        cleanup_BaseJob_task,
        cleanup_sessions_task,
    ] >> analyze_query_task