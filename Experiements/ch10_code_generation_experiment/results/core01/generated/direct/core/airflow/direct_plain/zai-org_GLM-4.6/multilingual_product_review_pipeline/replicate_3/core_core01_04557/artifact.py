from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.docker import DockerOperator
from airflow.providers.filesystem.sensors.file import FileSensor

with DAG(
    dag_id="multilingual_product_review_pipeline",
    dag_display_name="multilingual_product_review_analysis_v1",
    description="Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    schedule_interval=None,
    tags=["data_science", "nlp", "batch"],
    default_args={
        "retries": 1,
    },
) as dag:
    
    # Sensor to wait for input file
    wait_for_reviews = FileSensor(
        task_id="wait_for_reviews",
        filepath="/opt/airflow/data/reviews.csv",
        poke_interval=30,
        timeout=300,
        mode="poke",
    )

    # Step 1: Load and modify reviews
    load_and_modify_reviews = DockerOperator(
        task_id="load_and_modify_reviews",
        image="data-processor:latest",
        command=[
            "python",
            "process_reviews.py",
            "--input-pattern", "reviews.csv",
            "--output-pattern", "table_data_2.json",
            "--dataset-id", "2",
            "--date-column", "submission_date",
            "--table-name", "JOT_"
        ],
        mounts=[
            {
                "source": "/opt/airflow/data",
                "target": "/data",
                "type": "bind",
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 2: Detect language
    detect_language = DockerOperator(
        task_id="detect_language",
        image="language-detector:latest",
        command=[
            "python",
            "detect_language.py",
            "--input", "table_data_2.json",
            "--output", "lang_detected_2.json",
            "--text-column", "review_text",
            "--lang-column", "language_code"
        ],
        mounts=[
            {
                "source": "/opt/airflow/data",
                "target": "/data",
                "type": "bind",
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 3: Analyze sentiment
    analyze_sentiment = DockerOperator(
        task_id="analyze_sentiment",
        image="sentiment-analyzer:latest",
        command=[
            "python",
            "analyze_sentiment.py",
            "--input", "lang_detected_2.json",
            "--output", "sentiment_analyzed_2.json",
            "--model", "distilbert-base-uncased-finetuned-sst-2-english"
        ],
        mounts=[
            {
                "source": "/opt/airflow/data",
                "target": "/data",
                "type": "bind",
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 4: Extract features
    extract_features = DockerOperator(
        task_id="extract_features",
        image="feature-extractor:latest",
        command=[
            "python",
            "extract_features.py",
            "--input", "sentiment_analyzed_2.json",
            "--output", "column_extended_2.json"
        ],
        mounts=[
            {
                "source": "/opt/airflow/data",
                "target": "/data",
                "type": "bind",
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 5: Save enriched reviews
    save_enriched_reviews = DockerOperator(
        task_id="save_enriched_reviews",
        image="data-saver:latest",
        command=[
            "python",
            "save_enriched.py",
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv"
        ],
        mounts=[
            {
                "source": "/opt/airflow/data",
                "target": "/data",
                "type": "bind",
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Define dependencies
    wait_for_reviews >> load_and_modify_reviews
    load_and_modify_reviews >> detect_language
    detect_language >> analyze_sentiment
    analyze_sentiment >> extract_features
    extract_features >> save_enriched_reviews