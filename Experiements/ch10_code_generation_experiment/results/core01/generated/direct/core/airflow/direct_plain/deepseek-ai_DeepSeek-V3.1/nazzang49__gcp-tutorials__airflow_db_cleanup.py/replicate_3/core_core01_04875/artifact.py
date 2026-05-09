from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def print_configuration(**kwargs):
    from airflow.models import Variable
    import logging
    
    DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
    ENABLE_DELETE = True
    PRINT_DELETES = False
    
    try:
        max_age_days = Variable.get('airflow_db_cleanup__max_db_entry_age_in_days', 
                                   default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS)
        max_age_days = int(max_age_days)
    except:
        max_age_days = DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
        
    max_date = datetime.now() - timedelta(days=max_age_days)
    
    logging.info(f"Configuration: MAX_DB_ENTRY_AGE_IN_DAYS={max_age_days}, "
                 f"ENABLE_DELETE={ENABLE_DELETE}, PRINT_DELETES={PRINT_DELETES}")
    
    kwargs['ti'].xcom_push(key='max_date', value=max_date)
    kwargs['ti'].xcom_push(key='enable_delete', value=ENABLE_DELETE)
    kwargs['ti'].xcom_push(key='print_deletes', value=PRINT_DELETES)

def cleanup_table(**kwargs):
    from airflow.models import Base
    from airflow.settings import Session
    import logging
    
    ti = kwargs['ti']
    max_date = ti.xcom_pull(task_ids='print_configuration', key='max_date')
    enable_delete = ti.xcom_pull(task_ids='print_configuration', key='enable_delete')
    print_deletes = ti.xcom_pull(task_ids='print_configuration', key='print_deletes')
    
    table_name = kwargs.get('table_name')
    model_class = kwargs.get('model_class')
    age_check_column = kwargs.get('age_check_column', 'execution_date')
    keep_last = kwargs.get('keep_last', False)
    keep_last_filters = kwargs.get('keep_last_filters', None)
    keep_last_group_by = kwargs.get('keep_last_group_by', None)
    do_not_delete_by_dag_id = kwargs.get('do_not_delete_by_dag_id', None)
    
    session = Session()
    
    try:
        query = session.query(model_class).filter(
            getattr(model_class, age_check_column) < max_date
        )
        
        if do_not_delete_by_dag_id:
            query = query.filter(model_class.dag_id.notin_(do_not_delete_by_dag_id))
            
        if keep_last:
            # Implementation for keeping last entries would go here
            pass
            
        count = query.count()
        logging.info(f"Found {count} old entries in {table_name} to delete")
        
        if enable_delete and count > 0:
            query.delete(synchronize_session=False)
            session.commit()
            logging.info(f"Deleted {count} entries from {table_name}")
        elif print_deletes:
            logging.info(f"Would delete {count} entries from {table_name} (dry run)")
            
    except Exception as e:
        logging.error(f"Error cleaning up {table_name}: {str(e)}")
        session.rollback()
        raise
    finally:
        session.close()

def cleanup_sessions(**kwargs):
    from airflow.models import Session as SessionModel
    from airflow.settings import Session
    import logging
    
    session = Session()
    
    try:
        # Clean up expired sessions
        expired_sessions = session.query(SessionModel).filter(
            SessionModel.expiry < datetime.now()
        )
        
        count = expired_sessions.count()
        logging.info(f"Found {count} expired sessions to delete")
        
        expired_sessions.delete(synchronize_session=False)
        session.commit()
        logging.info(f"Deleted {count} expired sessions")
        
    except Exception as e:
        logging.error(f"Error cleaning up sessions: {str(e)}")
        session.rollback()
        raise
    finally:
        session.close()

def analyze_query(**kwargs):
    from airflow.settings import Session
    import logging
    
    session = Session()
    
    try:
        # Run ANALYZE on all tables to update statistics
        session.execute("ANALYZE")
        session.commit()
        logging.info("Database analyze completed successfully")
        
    except Exception as e:
        logging.error(f"Error running analyze: {str(e)}")
        session.rollback()
        raise
    finally:
        session.close()

with DAG(
    'airflow_db_cleanup',
    default_args=default_args,
    description='Periodically clean out old metadata entries from Airflow database tables',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['maintenance', 'database', 'cleanup'],
) as dag:

    print_configuration_task = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
        provide_context=True,
    )

    # Import all required models
    from airflow.models import DagRun, TaskInstance, Log, XCom, SlaMiss, DagModel, \
        TaskReschedule, TaskFail, RenderedTaskInstanceFields, ImportError, BaseJob

    cleanup_dag_run = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'dag_run',
            'model_class': DagRun,
            'age_check_column': 'execution_date',
            'keep_last': True
        },
        provide_context=True,
    )

    cleanup_task_instance = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'task_instance',
            'model_class': TaskInstance,
            'age_check_column': 'execution_date',
            'keep_last': True
        },
        provide_context=True,
    )

    cleanup_log = PythonOperator(
        task_id='cleanup_Log',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'log',
            'model_class': Log,
            'age_check_column': 'dttm'
        },
        provide_context=True,
    )

    cleanup_xcom = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'xcom',
            'model_class': XCom,
            'age_check_column': 'timestamp'
        },
        provide_context=True,
    )

    cleanup_sla_miss = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'sla_miss',
            'model_class': SlaMiss,
            'age_check_column': 'execution_date'
        },
        provide_context=True,
    )

    cleanup_dag_model = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'dag',
            'model_class': DagModel,
            'age_check_column': 'last_parsed_time'
        },
        provide_context=True,
    )

    cleanup_task_reschedule = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'task_reschedule',
            'model_class': TaskReschedule,
            'age_check_column': 'execution_date'
        },
        provide_context=True,
    )

    cleanup_task_fail = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'task_fail',
            'model_class': TaskFail,
            'age_check_column': 'execution_date'
        },
        provide_context=True,
    )

    cleanup_rendered_task_instance_fields = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'rendered_task_instance_fields',
            'model_class': RenderedTaskInstanceFields,
            'age_check_column': 'execution_date'
        },
        provide_context=True,
    )

    cleanup_import_error = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'import_error',
            'model_class': ImportError,
            'age_check_column': 'timestamp',
            'do_not_delete_by_dag_id': ['airflow_db_cleanup']  # Keep errors for this DAG
        },
        provide_context=True,
    )

    cleanup_base_job = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=cleanup_table,
        op_kwargs={
            'table_name': 'job',
            'model_class': BaseJob,
            'age_check_column': 'latest_heartbeat'
        },
        provide_context=True,
    )

    cleanup_sessions_task = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
        provide_context=True,
    )

    analyze_query_task = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
        provide_context=True,
    )

    # Set up dependencies
    print_configuration_task >> [
        cleanup_dag_run,
        cleanup_task_instance,
        cleanup_log,
        cleanup_xcom,
        cleanup_sla_miss,
        cleanup_dag_model,
        cleanup_task_reschedule,
        cleanup_task_fail,
        cleanup_rendered_task_instance_fields,
        cleanup_import_error,
        cleanup_base_job,
        cleanup_sessions_task
    ]

    [
        cleanup_dag_run,
        cleanup_task_instance,
        cleanup_log,
        cleanup_xcom,
        cleanup_sla_miss,
        cleanup_dag_model,
        cleanup_task_reschedule,
        cleanup_task_fail,
        cleanup_rendered_task_instance_fields,
        cleanup_import_error,
        cleanup_base_job,
        cleanup_sessions_task
    ] >> analyze_query_task