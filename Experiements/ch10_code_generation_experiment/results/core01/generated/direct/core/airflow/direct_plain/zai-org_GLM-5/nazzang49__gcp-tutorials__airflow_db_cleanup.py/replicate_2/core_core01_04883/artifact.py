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
from airflow.models import Variable
from airflow.utils.session import create_session

# Configuration defaults
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

logger = logging.getLogger(__name__)


def print_configuration(**context):
    """Load and validate configuration parameters for the cleanup process."""
    max_db_entry_age_in_days = int(
        Variable.get(
            'airflow_db_cleanup__max_db_entry_age_in_days',
            default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
        )
    )
    
    max_date = datetime.now() - timedelta(days=max_db_entry_age_in_days)
    
    logger.info("Configuration:")
    logger.info("  max_db_entry_age_in_days: %s", max_db_entry_age_in_days)
    logger.info("  max_date: %s", max_date)
    logger.info("  enable_delete: %s", ENABLE_DELETE)
    logger.info("  print_deletes: %s", PRINT_DELETES)
    
    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    context['ti'].xcom_push(key='max_db_entry_age_in_days', value=max_db_entry_age_in_days)
    
    return max_date.isoformat()


def cleanup_table(
    model_class,
    age_check_column,
    max_date,
    keep_last=False,
    keep_last_filters=None,
    keep_last_group_by=None,
    do_not_delete_by_dag_id=False
):
    """Generic cleanup function for Airflow metadata tables."""
    session = create_session()
    try:
        table_name = getattr(model_class, '__tablename__', model_class.__name__)
        logger.info("Cleaning up %s table", table_name)
        logger.info("  max_date: %s", max_date)
        logger.info("  age_check_column: %s", age_check_column)
        
        query = session.query(model_class)
        
        if age_check_column:
            column = getattr(model_class, age_check_column, None)
            if column is not None:
                query = query.filter(column < max_date)
        
        if do_not_delete_by_dag_id and hasattr(model_class, 'dag_id'):
            pass
        
        count = query.count()
        logger.info("Found %d entries to clean up in %s", count, table_name)
        
        if ENABLE_DELETE:
            if PRINT_DELETES:
                entries = query.all()
                for entry in entries:
                    logger.info("Would delete: %s", entry)
            
            deleted = query.delete(synchronize_session=False)
            session.commit()
            logger.info("Deleted %d entries from %s", deleted, table_name)
        else:
            logger.info("Would delete %d entries from %s (dry run)", count, table_name)
        
        return count
    except Exception as e:
        session.rollback()
        logger.error("Error cleaning up table: %s", e)
        raise
    finally:
        session.close()


def cleanup_dag_run(**context):
    """Clean up old DagRun entries from the metadata database."""
    from airflow.models import DagRun
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=DagRun,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True,
        keep_last_filters=None,
        keep_last_group_by=None
    )


def cleanup_task_instance(**context):
    """Clean up old TaskInstance entries from the metadata database."""
    from airflow.models import TaskInstance
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=TaskInstance,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_log(**context):
    """Clean up old Log entries from the metadata database."""
    from airflow.models import Log
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=Log,
        age_check_column='dttm',
        max_date=max_date,
        keep_last=True
    )


def cleanup_xcom(**context):
    """Clean up old XCom entries from the metadata database."""
    from airflow.models import XCom
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=XCom,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_sla_miss(**context):
    """Clean up old SlaMiss entries from the metadata database."""
    from airflow.models import SlaMiss
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=SlaMiss,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_dag_model(**context):
    """Clean up old DagModel entries from the metadata database."""
    from airflow.models import DagModel
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=DagModel,
        age_check_column='last_scheduler_run',
        max_date=max_date,
        keep_last=True
    )


def cleanup_task_reschedule(**context):
    """Clean up old TaskReschedule entries from the metadata database."""
    from airflow.models import TaskReschedule
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=TaskReschedule,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_task_fail(**context):
    """Clean up old TaskFail entries from the metadata database."""
    from airflow.models import TaskFail
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=TaskFail,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_rendered_task_instance_fields(**context):
    """Clean up old RenderedTaskInstanceFields entries from the metadata database."""
    from airflow.models import RenderedTaskInstanceFields
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=RenderedTaskInstanceFields,
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_import_error(**context):
    """Clean up old ImportError entries from the metadata database."""
    from airflow.models import ImportError as AirflowImportError
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=AirflowImportError,
        age_check_column='timestamp',
        max_date=max_date,
        keep_last=True,
        do_not_delete_by_dag_id=True
    )


def cleanup_base_job(**context):
    """Clean up old Job/BaseJob entries from the metadata database."""
    from airflow.jobs.base_job import BaseJob
    
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = datetime.fromisoformat(max_date_str)
    
    return cleanup_table(
        model_class=BaseJob,
        age_check_column='end_date',
        max_date=max_date,
        keep_last=True
    )


def cleanup_sessions(**context):
    """Clean up expired sessions from the session table."""
    session = create_session()
    try:
        logger.info("Cleaning up expired sessions")
        
        current_time = datetime.now()
        
        result = session.execute(
            "DELETE FROM session WHERE expiry < :current_time",
            {"current_time": current_time}
        )
        session.commit()
        
        count = result.rowcount if hasattr(result, 'rowcount') else 0
        logger.info("Deleted %d expired sessions", count)
        
        return count
    except Exception as e:
        session.rollback()
        logger.warning("Could not clean up sessions: %s", e)
        return 0
    finally:
        session.close()


def analyze_query(**context):
    """Run database analyze to update statistics after cleanup operations."""
    session = create_session()
    try:
        logger.info("Running ANALYZE on database tables to update statistics")
        
        tables = [
            'dag_run', 'task_instance', 'log', 'xcom', 'sla_miss',
            'dag', 'task_reschedule', 'task_fail',
            'rendered_task_instance_fields', 'import_error', 'job', 'session'
        ]
        
        for table in tables:
            try:
                session.execute(f"ANALYZE {table}")
                logger.info("Analyzed table: %s", table)
            except Exception as e:
                logger.warning("Could not analyze table %s: %s", table, e)
        
        session.commit()
        logger.info("Database analysis complete")
        
    except Exception as e:
        logger.error("Error during database analysis: %s", e)
        session.rollback()
        raise
    finally:
        session.close()


with DAG(
    dag_id='airflow_db_cleanup',
    default_args=default_args,
    description='Periodically clean out old metadata entries from various database tables',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['maintenance', 'data_platform_maintenance'],
) as dag:
    
    print_configuration_task = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )
    
    cleanup_DagRun = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=cleanup_dag_run,
    )
    
    cleanup_TaskInstance = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=cleanup_task_instance,
    )
    
    cleanup_Log = PythonOperator(
        task_id='cleanup_Log',
        python_callable=cleanup_log,
    )
    
    cleanup_XCom = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=cleanup_xcom,
    )
    
    cleanup_SlaMiss = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=cleanup_sla_miss,
    )
    
    cleanup_DagModel = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=cleanup_dag_model,
    )
    
    cleanup_TaskReschedule = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=cleanup_task_reschedule,
    )
    
    cleanup_TaskFail = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=cleanup_task_fail,
    )
    
    cleanup_RenderedTaskInstanceFields = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=cleanup_rendered_task_instance_fields,
    )
    
    cleanup_ImportError = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_import_error,
    )
    
    cleanup_BaseJob = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=cleanup_base_job,
    )
    
    cleanup_sessions = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )
    
    analyze_query = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )
    
    # Fan out from print_configuration to all cleanup tasks (except cleanup_sessions)
    print_configuration_task >> [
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
    ]
    
    # Fan in: all cleanup tasks converge to analyze_query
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