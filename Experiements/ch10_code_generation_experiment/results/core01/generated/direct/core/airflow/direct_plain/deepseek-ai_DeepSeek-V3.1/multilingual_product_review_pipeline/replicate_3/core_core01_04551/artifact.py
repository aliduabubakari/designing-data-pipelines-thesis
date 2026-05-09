from datetime import datetime
from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': datetime(2023, 1, 1),
}

with DAG(
    dag_id='multilingual_product_review_analysis_v1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['data_science'],
) as dag:

    # Sensors for input files
    wait_for_reviews = FileSensor(
        task_id='wait_for_reviews',
        filepath='reviews.csv',
        mode='poke',
        poke_interval=30,
        timeout=300,
    )

    # Pipeline tasks
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='unknown_ingest_image:latest',  # Replace with actual image
        command=[
            '--input_pattern', 'reviews.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'submission_date',
            '--table_name', 'JOT_'
        ],
        auto_remove=True,
        retries=1,
    )

    detect_language = DockerOperator(
        task_id='detect_language',
        image='unknown_language_detection_image:latest',  # Replace with actual image
        command=[
            '--input', 'table_data_2.json',
            '--output', 'lang_detected_2.json'
        ],
        auto_remove=True,
        retries=1,
    )

    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='unknown_sentiment_image:latest',  # Replace with actual image
        command=[
            '--input', 'lang_detected_2.json',
            '--output', 'sentiment_analyzed_2.json',
            '--model', 'distilbert-base-uncased-finetuned-sst-2-english'
        ],
        auto_remove=True,
        retries=1,
    )

    extract_features = DockerOperator(
        task_id='extract_features',
        image='unknown_feature_extraction_image:latest',  # Replace with actual image
        command=[
            '--input', 'sentiment_analyzed_2.json',
            '--output', 'column_extended_2.json'
        ],
        auto_remove=True,
        retries=1,
    )

    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='unknown_save_image:latest',  # Replace with actual image
        command=[
            '--input', 'column_extended_2.json',
            '--output', 'enriched_data_2.csv'
        ],
        auto_remove=True,
        retries=1,
    )

    # Define task dependencies
    wait_for_reviews >> load_and_modify_reviews
    load_and_modify_reviews >> detect_language
    detect_language >> analyze_sentiment
    analyze_sentiment >> extract_features
    extract_features >> save_enriched_reviews