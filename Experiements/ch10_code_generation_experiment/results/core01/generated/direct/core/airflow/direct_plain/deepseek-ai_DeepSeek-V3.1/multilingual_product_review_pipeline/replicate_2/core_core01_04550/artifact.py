from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    'owner': 'airflow',
    'retries': 1,
}

with DAG(
    dag_id='multilingual_product_review_analysis_v1',
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['data_science'],
) as dag:

    # Sensors for file existence
    wait_for_reviews = FileSensor(
        task_id='wait_for_reviews',
        filepath='reviews.csv',
        mode='poke',
        timeout=300,
        poke_interval=30,
    )

    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='unknown_image:latest',  # Replace with actual image
        command='python process.py --input_pattern=reviews.csv --output_pattern=table_data_2.json --dataset_id=2 --date_column=submission_date --table_name=JOT_',
        auto_remove=True,
        network_mode='bridge',
        mounts=[],  # Add required mounts if needed
        environment={},  # Add environment variables if needed
    )

    detect_language = DockerOperator(
        task_id='detect_language',
        image='unknown_image:latest',  # Replace with actual image
        command='python detect_lang.py --input table_data_2.json --output lang_detected_2.json',
        auto_remove=True,
        network_mode='bridge',
        mounts=[],
        environment={},
    )

    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='unknown_image:latest',  # Replace with actual image
        command='python sentiment.py --input lang_detected_2.json --output sentiment_analyzed_2.json --model distilbert-base-uncased-finetuned-sst-2-english',
        auto_remove=True,
        network_mode='bridge',
        mounts=[],
        environment={},
    )

    extract_features = DockerOperator(
        task_id='extract_features',
        image='unknown_image:latest',  # Replace with actual image
        command='python extract_features.py --input sentiment_analyzed_2.json --output column_extended_2.json',
        auto_remove=True,
        network_mode='bridge',
        mounts=[],
        environment={},
    )

    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='unknown_image:latest',  # Replace with actual image
        command='python save_enriched.py --input column_extended_2.json --output enriched_data_2.csv',
        auto_remove=True,
        network_mode='bridge',
        mounts=[],
        environment={},
    )

    # Define task dependencies
    wait_for_reviews >> load_and_modify_reviews
    load_and_modify_reviews >> detect_language
    detect_language >> analyze_sentiment
    analyze_sentiment >> extract_features
    extract_features >> save_enriched_reviews