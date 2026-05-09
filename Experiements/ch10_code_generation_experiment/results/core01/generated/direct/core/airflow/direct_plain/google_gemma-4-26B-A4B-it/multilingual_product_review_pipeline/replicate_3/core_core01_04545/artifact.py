from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_science',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Constants for the pipeline
IMAGE_NAME = "nlp-processing-pipeline:latest"  # Placeholder for the container registry image
DATA_DIR = "/opt/airflow/data"  # Assuming a mounted volume for filesystem access

with DAG(
    dag_id='multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset.',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_science', 'nlp'],
) as dag:

    start_pipeline = EmptyOperator(task_id='start_pipeline')

    # 1. load_and_modify_reviews
    # Mechanism: container_run
    # Inputs: reviews.csv | Outputs: table_data_2.json
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image=IMAGE_NAME,
        command='python run_ingestion.py --input_pattern reviews.csv --output_pattern table_data_2.json --dataset_id 2 --date_column submission_date --table_name JOT_',
        environment={
            'INPUT_FILE': 'reviews.csv',
            'OUTPUT_FILE': 'table_data_2.json'
        },
        mounts=[
            {'Source': DATA_DIR, 'Target': '/data', 'Type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 2. detect_language
    # Mechanism: container_run
    # Inputs: table_data_2.json | Outputs: lang_detected_2.json
    detect_language = DockerOperator(
        task_id='detect_language',
        image=IMAGE_NAME,
        command='python detect_lang.py --input table_data_2.json --output lang_detected_2.json',
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'lang_detected_2.json'
        },
        mounts=[
            {'Source': DATA_DIR, 'Target': '/data', 'Type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 3. analyze_sentiment
    # Mechanism: container_run
    # Inputs: lang_detected_2.json | Outputs: sentiment_analyzed_2.json
    # Model: distilbert-base-uncased-finetuned-sst-2-english
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image=IMAGE_NAME,
        command='python sentiment.py --input lang_detected_2.json --output sentiment_analyzed_2.json --model distilbert-base-uncased-finetuned-sst-2-english',
        environment={
            'INPUT_FILE': 'lang_detected_2.json',
            'OUTPUT_FILE': 'sentiment_analyzed_2.json'
        },
        mounts=[
            {'Source': DATA_DIR, 'Target': '/data', 'Type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 4. extract_features
    # Mechanism: container_run
    # Inputs: sentiment_analyzed_2.json | Outputs: column_extended_2.json
    extract_features = DockerOperator(
        task_id='extract_features',
        image=IMAGE_NAME,
        command='python extract_features.py --input sentiment_analyzed_2.json --output column_extended_2.json',
        environment={
            'INPUT_FILE': 'sentiment_analyzed_2.json',
            'OUTPUT_FILE': 'column_extended_2.json'
        },
        mounts=[
            {'Source': DATA_DIR, 'Target': '/data', 'Type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 5. save_enriched_reviews
    # Mechanism: container_run
    # Inputs: column_extended_2.json | Outputs: enriched_data_2.csv
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image=IMAGE_NAME,
        command='python save_data.py --input column_extended_2.json --output enriched_data_2.csv',
        environment={
            'INPUT_FILE': 'column_extended_2.json',
            'OUTPUT_FILE': 'enriched_data_2.csv'
        },
        mounts=[
            {'Source': DATA_DIR, 'Target': '/data', 'Type': 'bind'}
        ],
        network_mode='bridge'
    )

    end_pipeline = EmptyOperator(task_id='end_pipeline')

    # Explicit Dependencies
    start_pipeline >> load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews >> end_pipeline