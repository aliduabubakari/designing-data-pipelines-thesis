from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="airvisual_pipeline_lat_long_v1", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_get_airvisual_data_hourly():
        input_refs = {'config_file': 'config/config.conf'}
        output_refs = {'raw_json': '/opt/airflow/data/tmp_airvisual.json'}
        python_task = {'task_id': 'get_airvisual_data_hourly', 'input_refs': {'config_file': 'config/config.conf'}, 'output_refs': {'raw_json': '/opt/airflow/data/tmp_airvisual.json'}}
        print(python_task)
    get_airvisual_data_hourly = PythonOperator(task_id="get_airvisual_data_hourly", python_callable=_fn_get_airvisual_data_hourly, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_read_data_airvisual():
        input_refs = {'raw_json': '/opt/airflow/data/tmp_airvisual.json'}
        output_refs = {'validated_data': 'validated_airvisual_data'}
        python_task = {'task_id': 'read_data_airvisual', 'input_refs': {'raw_json': '/opt/airflow/data/tmp_airvisual.json'}, 'output_refs': {'validated_data': 'validated_airvisual_data'}}
        print(python_task)
    read_data_airvisual = PythonOperator(task_id="read_data_airvisual", python_callable=_fn_read_data_airvisual)
    def _fn_load_data_airvisual_to_postgresql():
        input_refs = {'validated_data': 'validated_airvisual_data', 'pollution_mapping': '/opt/airflow/config/mapping_main_pollution.json', 'weather_code_mapping': '/opt/airflow/config/mapping_weather_code.json'}
        output_refs = {'factairvisualtable': 'factairvisualtable', 'dimDateTimeTable': 'dimDateTimeTable', 'dimLocationTable': 'dimLocationTable', 'dimMainPollutionTable': 'dimMainPollutionTable'}
        python_task = {'task_id': 'load_data_airvisual_to_postgresql', 'input_refs': {'validated_data': 'validated_airvisual_data', 'pollution_mapping': '/opt/airflow/config/mapping_main_pollution.json', 'weather_code_mapping': '/opt/airflow/config/mapping_weather_code.json'}, 'output_refs': {'factairvisualtable': 'factairvisualtable', 'dimDateTimeTable': 'dimDateTimeTable', 'dimLocationTable': 'dimLocationTable', 'dimMainPollutionTable': 'dimMainPollutionTable'}}
        print(python_task)
    load_data_airvisual_to_postgresql = PythonOperator(task_id="load_data_airvisual_to_postgresql", python_callable=_fn_load_data_airvisual_to_postgresql)

    get_airvisual_data_hourly >> read_data_airvisual
    read_data_airvisual >> load_data_airvisual_to_postgresql
