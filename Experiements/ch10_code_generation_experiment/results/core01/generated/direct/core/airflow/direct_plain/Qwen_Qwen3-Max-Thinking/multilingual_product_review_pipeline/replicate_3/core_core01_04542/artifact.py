from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'data_science',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Multilingual Product Review Analysis',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_science'],
) as dag:

    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='review-preprocessor:latest',
        command=[
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    detect_language = DockerOperator(
        task_id='detect_language',
        image='language-detector:latest',
        command=[
            '--input_file', 'table_data_2.json',
            '--output_file', 'lang_detected_2.json'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='sentiment-analyzer:latest',
        command=[
            '--input_file', 'lang_detected_2.json',
            '--output_file', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    extract_features = DockerOperator(
        task_id='extract_features',
        image='feature-extractor:latest',
        command=[
            '--input_file', 'sentiment_analyzed_2.json',
            '--output_file', 'column_extended_2.json'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='review-saver:latest',
        command=[
            '--input_file', 'column_extended_2.json',
            '--output_file', 'enriched_data_2.csv'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews