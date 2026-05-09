from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_science',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Constants for container images (using placeholders as per instructions)
IMAGE_LOADER = "nlp-pipeline/loader:latest"
IMAGE_LANGUAGE_DETECTOR = "nlp-pipeline/language-detector:latest"
IMAGE_SENTIMENT_ANALYZER = "nlp-pipeline/sentiment-analyzer:latest"
IMAGE_FEATURE_EXTRACTOR = "nlp-pipeline/feature-extractor:latest"
IMAGE_SAVER = "nlp-pipeline/data-saver:latest"

with DAG(
    dag_id='multilingual_product_review_analysis_v1',
    default_args=default_args,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset.',
    schedule_interval=None,
    catchup=False,
    tags=['data_science', 'nlp'],
) as dag:

    start_pipeline = EmptyOperator(task_id='start_pipeline')

    # 1. load_and_modify_reviews
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image=IMAGE_LOADER,
        command=(
            'python main.py '
            '--input_pattern reviews.csv '
            '--output_pattern table_data_2.json '
            '--dataset_id 2 '
            '--date_column submission_date '
            '--table_name JOT_'
        ),
        environment={
            'INPUT_FILE': 'reviews.csv',
            'OUTPUT_FILE': 'table_data_2.json'
        },
        # Assuming local filesystem is mounted to /data in the container
        mounts=[
            {'source': '/tmp/review-data', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 2. detect_language
    detect_language = DockerOperator(
        task_id='detect_language',
        image=IMAGE_LANGUAGE_DETECTOR,
        command='python detect.py --input table_data_2.json --output lang_detected_2.json',
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'lang_detected_2.json'
        },
        mounts=[
            {'source': '/tmp/review-data', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 3. analyze_sentiment
    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image=IMAGE_SENTIMENT_ANALYZER,
        command=(
            'python analyze.py '
            '--input lang_detected_2.json '
            '--output sentiment_analyzed_2.json '
            '--model distilbert-base-uncased-finetuned-sst-2-english'
        ),
        environment={
            'INPUT_FILE': 'lang_detected_2.json',
            'OUTPUT_FILE': 'sentiment_analyzed_2.json'
        },
        mounts=[
            {'source': '/tmp/review-data', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 4. extract_features
    extract_features = DockerOperator(
        task_id='extract_features',
        image=IMAGE_FEATURE_EXTRACTOR,
        command='python extract.py --input sentiment_analyzed_2.json --output column_extended_2.json',
        environment={
            'INPUT_FILE': 'sentiment_analyzed_2.json',
            'OUTPUT_FILE': 'column_extended_2.json'
        },
        mounts=[
            {'source': '/tmp/review-data', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge'
    )

    # 5. save_enriched_reviews
    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image=IMAGE_SAVER,
        command='python save.py --input column_extended_2.json --output enriched_data_2.csv',
        environment={
            'INPUT_FILE': 'column_extended_2.json',
            'OUTPUT_FILE': 'enriched_data_2.csv'
        },
        mounts=[
            {'source': '/tmp/review-data', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge'
    )

    end_pipeline = EmptyOperator(task_id='end_pipeline')

    # Define Dependencies
    start_pipeline >> load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews >> end_pipeline