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
    Pushes max_date to XCom for downstream tasks.
    """
    from datetime import datetime, timedelta

    DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
    ENABLE_DELETE = True
    PRINT_DELETES = False

    max_db_entry_age_in_days = Variable.get(
        "airflow_db_cleanup__max_db_entry_age_in_days",
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    )
    max_db_entry_age_in_days = int(max_db_entry_age_in_days)

    max_date = datetime.utcnow() - timedelta(days=max_db_entry_age_in_days)

    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    context['ti'].xcom_push(key='enable_delete', value=ENABLE_DELETE)
    context['ti'].xcom_push(key='print_deletes', value=PRINT_DELETES)

    print(f"Configuration loaded: max_date={max_date}, enable_delete={ENABLE_DELETE}, print_deletes={PRINT_DELETES}")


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
    from airflow import settings
    from airflow.utils import timezone
    from sqlalchemy import and_, func
    import logging

    ti = context['ti']
    max_date_str = ti.xcom_pull(task_ids='print_configuration', key='max_date')
    enable_delete = ti.xcom_pull(task_ids='print_configuration', key='enable_delete')
    print_deletes = ti.xcom_pull(task_ids='print_configuration', key='print_deletes')

    max_date = timezone.parse(max_date_str)
    session = settings.Session()

    try:
        query = session.query(airflow_db_model).filter(
            age_check_column < max_date
        )

        if keep_last:
            if keep_last_filters is None:
                keep_last_filters = []
            if keep_last_group_by is None:
                keep_last_group_by = []

            subq = session.query(
                *[getattr(airflow_db_model, col) for col in keep_last_group_by],
                func.max(age_check_column).label('max_date')
            ).group_by(*[getattr(airflow_db_model, col) for col in keep_last_group_by]).subquery()

            filters = []
            for col in keep_last_group_by:
                filters.append(getattr(airflow_db_model, col) == getattr(subq.c, col))
            filters.append(age_check_column == subq.c.max_date)

            keep_query = session.query(airflow_db_model).join(
                subq, and_(*filters)
            )
            keep_ids = [row.id for row in keep_query.all()] if hasattr(airflow_db_model, 'id') else []

            if keep_ids:
                query = query.filter(~airflow_db_model.id.in_(keep_ids))

        if do_not_delete_by_dag_id:
            # This is specific to ImportError; skip deletion if dag_id is in a protected list
            # Since no protected list is provided, we skip this logic unless implemented
            pass

        if print_deletes:
            entries = query.all()
            logging.info(f"Deleting {len(entries)} entries from {table_name}")
            for entry in entries:
                logging.info(f"Deleting: {entry}")
        else:
            logging.info(f"Deleting entries from {table_name} older than {max_date}")

        if enable_delete:
            deleted_count = query.delete(synchronize_session=False)
            session.commit()
            logging.info(f"Deleted {deleted_count} rows from {table_name}")
        else:
            logging.info(f"DRY RUN: Would delete from {table_name}")

    except Exception as e:
        session.rollback()
        logging.error(f"Error cleaning up {table_name}: {e}")
        raise
    finally:
        session.close()


def cleanup_DagRun(**context):
    from airflow.models import DagRun
    _cleanup_table(
        table_name='dag_run',
        age_check_column=DagRun.execution_date,
        airflow_db_model=DagRun,
        keep_last=True,
        keep_last_filters=[],
        keep_last_group_by=['dag_id'],
        **context
    )


def cleanup_TaskInstance(**context):
    from airflow.models import TaskInstance
    _cleanup_table(
        table_name='task_instance',
        age_check_column=TaskInstance.execution_date,
        airflow_db_model=TaskInstance,
        keep_last=False,
        **context
    )


def cleanup_Log(**context):
    from airflow.models import Log
    _cleanup_table(
        table_name='log',
        age_check_column=Log.dttm,
        airflow_db_model=Log,
        keep_last=False,
        **context
    )


def cleanup_XCom(**context):
    from airflow.models import XCom
    _cleanup_table(
        table_name='xcom',
        age_check_column=XCom.timestamp,
        airflow_db_model=XCom,
        keep_last=False,
        **context
    )


def cleanup_SlaMiss(**context):
    from airflow.models import SlaMiss
    _cleanup_table(
        table_name='sla_miss',
        age_check_column=SlaMiss.execution_date,
        airflow_db_model=SlaMiss,
        keep_last=False,
        **context
    )


def cleanup_DagModel(**context):
    from airflow.models import DagModel
    _cleanup_table(
        table_name='dag',
        age_check_column=DagModel.last_scheduler_run,
        airflow_db_model=DagModel,
        keep_last=False,
        **context
    )


def cleanup_TaskReschedule(**context):
    from airflow.models import TaskReschedule
    _cleanup_table(
        table_name='task_reschedule',
        age_check_column=TaskReschedule.start_date,
        airflow_db_model=TaskReschedule,
        keep_last=False,
        **context
    )


def cleanup_TaskFail(**context):
    from airflow.models import TaskFail
    _cleanup_table(
        table_name='task_fail',
        age_check_column=TaskFail.end_date,
        airflow_db_model=TaskFail,
        keep_last=False,
        **context
    )


def cleanup_RenderedTaskInstanceFields(**context):
    from airflow.models import RenderedTaskInstanceFields
    _cleanup_table(
        table_name='rendered_task_instance_fields',
        age_check_column=RenderedTaskInstanceFields.execution_date,
        airflow_db_model=RenderedTaskInstanceFields,
        keep_last=False,
        **context
    )


def cleanup_ImportError(**context):
    from airflow.models import ImportError
    _cleanup_table(
        table_name='import_error',
        age_check_column=ImportError.timestamp,
        airflow_db_model=ImportError,
        keep_last=False,
        do_not_delete_by_dag_id=True,
        **context
    )


def cleanup_BaseJob(**context):
    from airflow.models import BaseJob
    _cleanup_table(
        table_name='job',
        age_check_column=BaseJob.latest_heartbeat,
        airflow_db_model=BaseJob,
        keep_last=False,
        **context
    )


def cleanup_sessions(**context):
    """
    Clean up expired sessions from the session table.
    Note: Airflow does not have a 'session' table in metadata DB by default.
    This step is likely a no-op or refers to a custom table. We implement as no-op with log.
    """
    import logging
    logging.info("Skipping cleanup_sessions: Airflow metadata DB does not contain a 'session' table.")


def analyze_query(**context):
    """
    Run database ANALYZE to update table statistics after cleanup.
    """
    from airflow import settings
    import logging

    session = settings.Session()
    try:
        session.execute("ANALYZE")
        session.commit()
        logging.info("ANALYZE executed successfully.")
    except Exception as e:
        session.rollback()
        logging.warning(f"ANALYZE failed (may not be supported on this database): {e}")
    finally:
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