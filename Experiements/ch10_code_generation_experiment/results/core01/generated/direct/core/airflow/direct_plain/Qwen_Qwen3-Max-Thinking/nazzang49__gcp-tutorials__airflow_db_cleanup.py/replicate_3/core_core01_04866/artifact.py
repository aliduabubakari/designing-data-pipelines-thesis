from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# DAG definition
dag = DAG(
    'airflow_db_cleanup',
    default_args=default_args,
    description='Periodically clean out old metadata entries from Airflow metadata database',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_platform_maintenance'],
)


def print_configuration(**context):
    """
    Load and validate configuration parameters for the cleanup process.
    """
    DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
    ENABLE_DELETE = True
    PRINT_DELETES = False

    max_db_entry_age_in_days = Variable.get(
        'airflow_db_cleanup__max_db_entry_age_in_days',
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    )
    max_db_entry_age_in_days = int(max_db_entry_age_in_days)

    from datetime import datetime, timedelta
    max_date = datetime.utcnow() - timedelta(days=max_db_entry_age_in_days)

    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    context['ti'].xcom_push(key='enable_delete', value=ENABLE_DELETE)
    context['ti'].xcom_push(key='print_deletes', value=PRINT_DELETES)


def _cleanup_table(
    table_name,
    age_check_column,
    airflow_db_model,
    keep_last=False,
    keep_last_filters=None,
    keep_last_group_by=None,
    do_not_delete_by_dag_id=False,
    **context
):
    """
    Generic function to clean up a table in the Airflow metadata database.
    """
    from airflow.settings import Session
    from airflow.utils import timezone
    from sqlalchemy import and_, or_
    import logging

    session = Session()
    max_date_str = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    max_date = timezone.parse(max_date_str)
    enable_delete = context['ti'].xcom_pull(task_ids='print_configuration', key='enable_delete')
    print_deletes = context['ti'].xcom_pull(task_ids='print_configuration', key='print_deletes')

    logging.info(f"Cleaning table {table_name} with max_date={max_date}")

    query = session.query(airflow_db_model).filter(
        getattr(airflow_db_model, age_check_column) < max_date
    )

    if keep_last and keep_last_filters and keep_last_group_by:
        # This is a simplified version; actual implementation may vary
        subquery = session.query(
            getattr(airflow_db_model, keep_last_group_by),
            getattr(airflow_db_model, age_check_column)
        ).filter(
            and_(*keep_last_filters)
        ).order_by(
            getattr(airflow_db_model, age_check_column).desc()
        ).distinct(
            getattr(airflow_db_model, keep_last_group_by)
        ).subquery()

        query = query.filter(
            ~and_(
                getattr(airflow_db_model, keep_last_group_by) == subquery.c[keep_last_group_by],
                getattr(airflow_db_model, age_check_column) == subquery.c[age_check_column]
            )
        )

    if do_not_delete_by_dag_id:
        # Example: skip deletion for certain DAGs
        pass

    if print_deletes:
        for row in query.all():
            logging.info(f"Would delete: {row}")

    if enable_delete:
        deleted_count = query.delete(synchronize_session=False)
        logging.info(f"Deleted {deleted_count} rows from {table_name}")
    else:
        logging.info("Deletion is disabled.")

    session.commit()
    session.close()


def cleanup_DagRun(**context):
    from airflow.models import DagRun
    _cleanup_table(
        table_name='dag_run',
        age_check_column='execution_date',
        airflow_db_model=DagRun,
        keep_last=True,
        keep_last_filters=[],
        keep_last_group_by='dag_id',
        **context
    )


def cleanup_TaskInstance(**context):
    from airflow.models import TaskInstance
    _cleanup_table(
        table_name='task_instance',
        age_check_column='execution_date',
        airflow_db_model=TaskInstance,
        **context
    )


def cleanup_Log(**context):
    from airflow.models import Log
    _cleanup_table(
        table_name='log',
        age_check_column='dttm',
        airflow_db_model=Log,
        **context
    )


def cleanup_XCom(**context):
    from airflow.models import XCom
    _cleanup_table(
        table_name='xcom',
        age_check_column='timestamp',
        airflow_db_model=XCom,
        **context
    )


def cleanup_SlaMiss(**context):
    from airflow.models import SlaMiss
    _cleanup_table(
        table_name='sla_miss',
        age_check_column='execution_date',
        airflow_db_model=SlaMiss,
        **context
    )


def cleanup_DagModel(**context):
    from airflow.models import DagModel
    _cleanup_table(
        table_name='dag',
        age_check_column='last_scheduler_run',
        airflow_db_model=DagModel,
        **context
    )


def cleanup_TaskReschedule(**context):
    from airflow.models import TaskReschedule
    _cleanup_table(
        table_name='task_reschedule',
        age_check_column='end_date',
        airflow_db_model=TaskReschedule,
        **context
    )


def cleanup_TaskFail(**context):
    from airflow.models import TaskFail
    _cleanup_table(
        table_name='task_fail',
        age_check_column='end_date',
        airflow_db_model=TaskFail,
        **context
    )


def cleanup_RenderedTaskInstanceFields(**context):
    from airflow.models import RenderedTaskInstanceFields
    _cleanup_table(
        table_name='rendered_task_instance_fields',
        age_check_column='execution_date',
        airflow_db_model=RenderedTaskInstanceFields,
        **context
    )


def cleanup_ImportError(**context):
    from airflow.models import ImportError
    _cleanup_table(
        table_name='import_error',
        age_check_column='timestamp',
        airflow_db_model=ImportError,
        do_not_delete_by_dag_id=True,
        **context
    )


def cleanup_BaseJob(**context):
    from airflow.models import BaseJob
    _cleanup_table(
        table_name='job',
        age_check_column='latest_heartbeat',
        airflow_db_model=BaseJob,
        **context
    )


def cleanup_sessions(**context):
    """
    Clean up expired sessions from the session table.
    """
    from airflow.settings import Session
    from datetime import datetime, timedelta
    import logging

    session = Session()
    # Assuming session table uses 'expiry' column; adjust if different
    expiry_threshold = datetime.utcnow() - timedelta(hours=24)
    deleted_count = session.execute(
        "DELETE FROM session WHERE expiry < :expiry",
        {"expiry": expiry_threshold}
    ).rowcount
    logging.info(f"Deleted {deleted_count} expired sessions")
    session.commit()
    session.close()


def analyze_query(**context):
    """
    Run database analyze to update statistics after cleanup operations.
    """
    from airflow.settings import Session
    import logging

    session = Session()
    # This is database-specific; example for PostgreSQL
    try:
        session.execute("ANALYZE")
        logging.info("ANALYZE executed successfully.")
    except Exception as e:
        logging.warning(f"ANALYZE failed: {e}. Skipping.")
    session.commit()
    session.close()


# Task definitions
print_configuration_task = PythonOperator(
    task_id='print_configuration',
    python_callable=print_configuration,
    dag=dag,
)

cleanup_DagRun_task = PythonOperator(
    task_id='cleanup_DagRun',
    python_callable=cleanup_DagRun,
    dag=dag,
)

cleanup_TaskInstance_task = PythonOperator(
    task_id='cleanup_TaskInstance',
    python_callable=cleanup_TaskInstance,
    dag=dag,
)

cleanup_Log_task = PythonOperator(
    task_id='cleanup_Log',
    python_callable=cleanup_Log,
    dag=dag,
)

cleanup_XCom_task = PythonOperator(
    task_id='cleanup_XCom',
    python_callable=cleanup_XCom,
    dag=dag,
)

cleanup_SlaMiss_task = PythonOperator(
    task_id='cleanup_SlaMiss',
    python_callable=cleanup_SlaMiss,
    dag=dag,
)

cleanup_DagModel_task = PythonOperator(
    task_id='cleanup_DagModel',
    python_callable=cleanup_DagModel,
    dag=dag,
)

cleanup_TaskReschedule_task = PythonOperator(
    task_id='cleanup_TaskReschedule',
    python_callable=cleanup_TaskReschedule,
    dag=dag,
)

cleanup_TaskFail_task = PythonOperator(
    task_id='cleanup_TaskFail',
    python_callable=cleanup_TaskFail,
    dag=dag,
)

cleanup_RenderedTaskInstanceFields_task = PythonOperator(
    task_id='cleanup_RenderedTaskInstanceFields',
    python_callable=cleanup_RenderedTaskInstanceFields,
    dag=dag,
)

cleanup_ImportError_task = PythonOperator(
    task_id='cleanup_ImportError',
    python_callable=cleanup_ImportError,
    dag=dag,
)

cleanup_BaseJob_task = PythonOperator(
    task_id='cleanup_BaseJob',
    python_callable=cleanup_BaseJob,
    dag=dag,
)

cleanup_sessions_task = PythonOperator(
    task_id='cleanup_sessions',
    python_callable=cleanup_sessions,
    dag=dag,
)

analyze_query_task = PythonOperator(
    task_id='analyze_query',
    python_callable=analyze_query,
    dag=dag,
)

# Set dependencies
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
    cleanup_sessions_task,
]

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