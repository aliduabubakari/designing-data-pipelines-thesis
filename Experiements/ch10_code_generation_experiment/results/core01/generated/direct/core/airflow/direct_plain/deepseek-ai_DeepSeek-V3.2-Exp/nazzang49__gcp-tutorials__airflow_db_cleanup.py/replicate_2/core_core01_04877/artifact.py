from datetime import datetime, timedelta
from typing import Dict, Any, Optional

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.session import create_session
from sqlalchemy import and_, func, text
from sqlalchemy.orm import Query

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    dag_id='airflow_db_cleanup',
    description='Periodically clean out old metadata entries from various database tables',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['data_platform_maintenance', 'database', 'cleanup'],
)

DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

def print_configuration(**kwargs) -> str:
    """
    Load and validate configuration parameters for the cleanup process.
    Returns max_date string in format 'YYYY-MM-DD'.
    """
    from airflow.models.variable import Variable
    
    try:
        var_value = Variable.get('airflow_db_cleanup__max_db_entry_age_in_days', 
                                default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS)
        max_age_days = int(var_value)
    except Exception:
        max_age_days = DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    
    max_date = (datetime.now() - timedelta(days=max_age_days)).strftime('%Y-%m-%d')
    
    print(f"Configuration:")
    print(f"  Max DB entry age in days: {max_age_days}")
    print(f"  Max date for cleanup: {max_date}")
    print(f"  Enable delete: {ENABLE_DELETE}")
    print(f"  Print deletes: {PRINT_DELETES}")
    
    kwargs['ti'].xcom_push(key='max_date', value=max_date)
    return max_date

def cleanup_table(
    table_name: str,
    age_check_column: str,
    max_date: str,
    keep_last: bool = False,
    keep_last_filters: Optional[Dict] = None,
    keep_last_group_by: Optional[str] = None,
    do_not_delete_by_dag_id: bool = False,
    **kwargs
) -> int:
    """
    Generic cleanup function for Airflow metadata tables.
    """
    from airflow.models.base import Base
    
    with create_session() as session:
        model = Base.metadata.tables.get(table_name)
        if model is None:
            print(f"Table {table_name} not found in metadata")
            return 0
        
        query = session.query(model)
        
        if do_not_delete_by_dag_id:
            query = query.filter(model.c.dag_id.is_(None))
        
        if keep_last and keep_last_filters and keep_last_group_by:
            subquery = session.query(
                func.max(model.c[keep_last_group_by]).label('max_id')
            )
            for column, value in keep_last_filters.items():
                subquery = subquery.filter(model.c[column] == value)
            subquery = subquery.group_by(model.c[keep_last_group_by])
            
            max_ids = [row[0] for row in subquery.all()]
            if max_ids:
                query = query.filter(~model.c.id.in_(max_ids))
        
        date_filter = text(f"{age_check_column} < '{max_date}'")
        query = query.filter(date_filter)
        
        count = query.count()
        
        if ENABLE_DELETE and count > 0:
            if PRINT_DELETES:
                print(f"Deleting {count} rows from {table_name}")
            query.delete(synchronize_session=False)
            session.commit()
        else:
            print(f"Would delete {count} rows from {table_name} (dry run)")
        
        return count

def cleanup_DagRun(**kwargs) -> int:
    """Clean up old DagRun entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='dag_run',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=True,
        keep_last_filters={'state': 'running'},
        keep_last_group_by='dag_id',
        **kwargs
    )

def cleanup_TaskInstance(**kwargs) -> int:
    """Clean up old TaskInstance entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='task_instance',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_Log(**kwargs) -> int:
    """Clean up old Log entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='log',
        age_check_column='dttm',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_XCom(**kwargs) -> int:
    """Clean up old XCom entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='xcom',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_SlaMiss(**kwargs) -> int:
    """Clean up old SlaMiss entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='sla_miss',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_DagModel(**kwargs) -> int:
    """Clean up old DagModel entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='dag',
        age_check_column='last_parsed',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_TaskReschedule(**kwargs) -> int:
    """Clean up old TaskReschedule entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='task_reschedule',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_TaskFail(**kwargs) -> int:
    """Clean up old TaskFail entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='task_fail',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_RenderedTaskInstanceFields(**kwargs) -> int:
    """Clean up old RenderedTaskInstanceFields entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='rendered_task_instance_fields',
        age_check_column='execution_date',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_ImportError(**kwargs) -> int:
    """Clean up old ImportError entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='import_error',
        age_check_column='timestamp',
        max_date=max_date,
        keep_last=False,
        do_not_delete_by_dag_id=True,
        **kwargs
    )

def cleanup_BaseJob(**kwargs) -> int:
    """Clean up old Job/BaseJob entries."""
    max_date = kwargs['ti'].xcom_pull(key='max_date', task_ids='print_configuration')
    return cleanup_table(
        table_name='job',
        age_check_column='latest_heartbeat',
        max_date=max_date,
        keep_last=False,
        **kwargs
    )

def cleanup_sessions(**kwargs) -> int:
    """Clean up expired sessions from the session table."""
    from airflow.models.base import Base
    
    with create_session() as session:
        model = Base.metadata.tables.get('session')
        if model is None:
            print("Session table not found in metadata")
            return 0
        
        query = session.query(model).filter(
            model.c.expiry < datetime.now()
        )
        
        count = query.count()
        
        if ENABLE_DELETE and count > 0:
            if PRINT_DELETES:
                print(f"Deleting {count} expired sessions")
            query.delete(synchronize_session=False)
            session.commit()
        else:
            print(f"Would delete {count} expired sessions (dry run)")
        
        return count

def analyze_query(**kwargs) -> None:
    """Run database analyze to update statistics after cleanup operations."""
    from airflow.models.base import Base
    from sqlalchemy import inspect
    
    with create_session() as session:
        inspector = inspect(session.bind)
        tables = inspector.get_table_names()
        
        for table in tables:
            if table in [
                'dag_run', 'task_instance', 'log', 'xcom', 'sla_miss',
                'dag', 'task_reschedule', 'task_fail', 'rendered_task_instance_fields',
                'import_error', 'job', 'session'
            ]:
                try:
                    session.execute(text(f'ANALYZE TABLE {table}'))
                    print(f"Analyzed table: {table}")
                except Exception as e:
                    print(f"Failed to analyze table {table}: {e}")
        
        session.commit()

# Create tasks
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

# Set up dependencies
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