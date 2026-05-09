from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineering',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2023, 1, 1),
}

with DAG(
    dag_id='multilingual_product_review_pipeline',
    dag_display_name='multilingual_product_review_analysis_v1',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    description='Multilingual Product Review Analysis Pipeline',
    tags=['data_science', 'nlp', 'batch']
) as dag:

    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='review_ingestion:latest',
        command=['python', 'process_reviews.py'],
        volumes={'/review-data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'INPUT_PATTERN': 'reviews.csv',
            'OUTPUT_PATTERN': 'table_data_2.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'submission_date',
            'TABLE_NAME': 'JOT_'
        },
        network_mode='bridge',
        api_version='auto',
        retries=1
    )

    detect_language = DockerOperator(
        task_id='detect_language',
        image='lang_detection:latest',
        command=['python', 'detect_lang.py'],
        volumes={'/review-data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'lang_detected_2.json',
            'TEXT_COLUMN': 'review_text',
            'LANG_COLUMN': 'language_code'
        },
        network_mode='bridge',
        api_version='auto',
        retries=1
    )

    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='sentiment_analysis:latest',
        command=['python', 'analyze_sentiment.py'],
        volumes={'/review-data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'INPUT_FILE': 'lang_detected_2.json',
            'OUTPUT_FILE': 'sentiment_analyzed_2.json',
            'MODEL_NAME': 'distilbert-base-uncased-finetuned-sst-2-english'
        },
        network_mode='bridge',
        api_version='auto',
        retries=1
    )

    extract_features = DockerOperator(
        task_id='extract_features',
        image='feature_extraction:latest',
        command=['python', 'extract_features.py'],
        volumes={'/review-data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'INPUT_FILE': 'sentiment_analyzed_2.json',
            'OUTPUT_FILE': 'column_extended_2.json',
            'FEATURE_SET': 'default'
        },
        network_mode='bridge',
        api_version='auto',
        retries=1
    )

    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='data_saver:latest',
        command=['python', 'save_enriched.py'],
        volumes={'/review-data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'INPUT_FILE': 'column_extended_2.json',
            'OUTPUT_FILE': 'enriched_data_2.csv'
        },
        network_mode='bridge',
        api_version='auto',
        retries=1
    )

    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews