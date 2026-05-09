from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def print_configuration(**kwargs):
    max_days = kwargs.get('maxDBEntryAgeInDays', 30)
    enable_delete = kwargs.get('ENABLE_DELETE', True)
    print_deletes = kwargs.get('PRINT_DELETES', False)
    max_date = datetime.now() - timedelta(days=max_days)
    kwargs['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    return max_date


def cleanup_DagRun(max_date, airflow_db_model, age_check_column, keep_last, keep_last_filters=None, keep_last_group_by=None, **kwargs):
    pass


def cleanup_TaskInstance(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_Log(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_XCom(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_SlaMiss(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_DagModel(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_TaskReschedule(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_TaskFail(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_RenderedTaskInstanceFields(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_ImportError(max_date, airflow_db_model, age_check_column, keep_last, do_not_delete_by_dag_id=None, **kwargs):
    pass


def cleanup_BaseJob(max_date, airflow_db_model, age_check_column, keep_last, **kwargs):
    pass


def cleanup_sessions(**kwargs):
    pass


def analyze_query(**kwargs):
    pass


default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='airflow_db_cleanup',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    tags=['maintenance', 'db_cleanup']
) as dag:

    t_print_config = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
        op_kwargs={
            'maxDBEntryAgeInDays': 30,
            'ENABLE_DELETE': True,
            'PRINT_DELETES': False
        }
    )

    t_cleanup_dagrun = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=cleanup_DagRun,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'DagRun',
            'age_check_column': 'execution_date',
            'keep_last': 10,
            'keep_last_filters': None,
            'keep_last_group_by': None
        }
    )

    t_cleanup_taskinstance = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=cleanup_TaskInstance,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'TaskInstance',
            'age_check_column': 'execution_date',
            'keep_last': 10
        }
    )

    t_cleanup_log = PythonOperator(
        task_id='cleanup_Log',
        python_callable=cleanup_Log,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'Log',
            'age_check_column': 'dttm',
            'keep_last': 10
        }
    )

    t_cleanup_xcom = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=cleanup_XCom,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'XCom',
            'age_check_column': 'timestamp',
            'keep_last': 10
        }
    )

    t_cleanup_slamiss = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=cleanup_SlaMiss,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'SlaMiss',
            'age_check_column': 'execution_date',
            'keep_last': 10
        }
    )

    t_cleanup_dagmodel = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=cleanup_DagModel,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'DagModel',
            'age_check_column': 'last_parsed_time',
            'keep_last': 10
        }
    )

    t_cleanup_taskreschedule = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=cleanup_TaskReschedule,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'TaskReschedule',
            'age_check_column': 'start_date',
            'keep_last': 10
        }
    )

    t_cleanup_taskfail = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=cleanup_TaskFail,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'TaskFail',
            'age_check_column': 'timestamp',
            'keep_last': 10
        }
    )

    t_cleanup_rendered = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=cleanup_RenderedTaskInstanceFields,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'RenderedTaskInstanceFields',
            'age_check_column': 'dttm',
            'keep_last': 10
        }
    )

    t_cleanup_importerror = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_ImportError,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'ImportError',
            'age_check_column': 'timestamp',
            'keep_last': 10,
            'do_not_delete_by_dag_id': None
        }
    )

    t_cleanup_basejob = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=cleanup_BaseJob,
        op_kwargs={
            'max_date': '{{ ti.xcom_pull(task_ids="print_configuration", key="max_date") }}',
            'airflow_db_model': 'BaseJob',
            'age_check_column': 'start_date',
            'keep_last': 10
        }
    )

    t_cleanup_sessions = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
        op_kwargs={}
    )

    t_analyze_query = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
        op_kwargs={},
        trigger_rule='all_done'
    )

    t_print_config >> [
        t_cleanup_dagrun,
        t_cleanup_taskinstance,
        t_cleanup_log,
        t_cleanup_xcom,
        t_cleanup_slamiss,
        t_cleanup_dagmodel,
        t_cleanup_taskreschedule,
        t_cleanup_taskfail,
        t_cleanup_rendered,
        t_cleanup_importerror,
        t_cleanup_basejob,
        t_cleanup_sessions
    ]

    [
        t_cleanup_dagrun,
        t_cleanup_taskinstance,
        t_cleanup_log,
        t_cleanup_xcom,
        t_cleanup_slamiss,
        t_cleanup_dagmodel,
        t_cleanup_taskreschedule,
        t_cleanup_taskfail,
        t_cleanup_rendered,
        t_cleanup_importerror,
        t_cleanup_basejob,
        t_cleanup_sessions
    ] >> t_analyze_query