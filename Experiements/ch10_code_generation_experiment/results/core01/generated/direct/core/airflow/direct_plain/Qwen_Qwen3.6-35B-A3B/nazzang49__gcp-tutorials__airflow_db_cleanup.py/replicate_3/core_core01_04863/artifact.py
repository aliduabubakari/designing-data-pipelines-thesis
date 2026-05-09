from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import (
    DagRun, TaskInstance, Log, XCom, SlaMiss, DagModel,
    TaskReschedule, TaskFail, RenderedTaskInstanceFields, ImportError, BaseJob
)
from airflow.utils.session import create_session

logger = logging.getLogger(__name__)

def print_configuration(**context):
    max_days = context.get('params', {}).get('maxDBEntryAgeInDays', 30)
    max_date = datetime.utcnow() - timedelta(days=max_days)
    context['ti'].xcom_push(key='max_date', value=max_date)
    logger.info(f"Configuration loaded: max_date={max_date}, max_days={max_days}")
    return max_date

def cleanup_DagRun(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(DagRun).filter(DagRun.execution_date < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned DagRun entries")

def cleanup_TaskInstance(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(TaskInstance).filter(TaskInstance.execution_date < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned TaskInstance entries")

def cleanup_Log(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(Log).filter(Log.dttm < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned Log entries")

def cleanup_XCom(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(XCom).filter(XCom.dttm < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned XCom entries")

def cleanup_SlaMiss(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(SlaMiss).filter(SlaMiss.execution_date < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned SlaMiss entries")

def cleanup_DagModel(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(DagModel).filter(DagModel.last_parsed_time < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned DagModel entries")

def cleanup_TaskReschedule(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(TaskReschedule).filter(TaskReschedule.start_date < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned TaskReschedule entries")

def cleanup_TaskFail(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(TaskFail).filter(TaskFail.dttm < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned TaskFail entries")

def cleanup_RenderedTaskInstanceFields(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(RenderedTaskInstanceFields).filter(RenderedTaskInstanceFields.dttm < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned RenderedTaskInstanceFields entries")

def cleanup_ImportError(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(ImportError).filter(ImportError.dttm < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned ImportError entries")

def cleanup_BaseJob(**context):
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    with create_session() as session:
        session.query(BaseJob).filter(BaseJob.end_date < max_date).delete(synchronize_session='fetch')
        session.commit()
    logger.info("Cleaned BaseJob entries")

def cleanup_sessions(**context):
    logger.info("Cleaning up expired session entries")
    # Note: Airflow does not maintain a default 'session' table in the metadata DB.
    # This function is a placeholder for custom session management or external session stores.
    pass

def analyze_query(**context):
    logger.info("Running database analyze to update statistics after cleanup")
    # In production, this could execute: session.execute(text("VACUUM ANALYZE;"))
    pass

with DAG(
    dag_id='airflow_db_cleanup',
    schedule_interval='@daily',
    catchup=False,
    start_date=datetime(2023, 1, 1),
    default_args={
        'retries': 1,
        'retry_delay': timedelta(minutes=1),
    },
    params={
        'maxDBEntryAgeInDays': 30,
        'ENABLE_DELETE': True,
        'PRINT_DELETES': False,
    },
    doc_md=__doc__,
) as dag:

    print_config = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    cleanup_tasks = [
        PythonOperator(task_id='cleanup_DagRun', python_callable=cleanup_DagRun),
        PythonOperator(task_id='cleanup_TaskInstance', python_callable=cleanup_TaskInstance),
        PythonOperator(task_id='cleanup_Log', python_callable=cleanup_Log),
        PythonOperator(task_id='cleanup_XCom', python_callable=cleanup_XCom),
        PythonOperator(task_id='cleanup_SlaMiss', python_callable=cleanup_SlaMiss),
        PythonOperator(task_id='cleanup_DagModel', python_callable=cleanup_DagModel),
        PythonOperator(task_id='cleanup_TaskReschedule', python_callable=cleanup_TaskReschedule),
        PythonOperator(task_id='cleanup_TaskFail', python_callable=cleanup_TaskFail),
        PythonOperator(task_id='cleanup_RenderedTaskInstanceFields', python_callable=cleanup_RenderedTaskInstanceFields),
        PythonOperator(task_id='cleanup_ImportError', python_callable=cleanup_ImportError),
        PythonOperator(task_id='cleanup_BaseJob', python_callable=cleanup_BaseJob),
        PythonOperator(task_id='cleanup_sessions', python_callable=cleanup_sessions),
    ]

    analyze = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    print_config >> cleanup_tasks
    cleanup_tasks >> analyze