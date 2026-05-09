from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "data_team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="multilingual_product_review_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["data_science", "nlp", "batch"],
) as dag:

    load_and_modify_reviews = DockerOperator(
        task_id="load_and_modify_reviews",
        image="review-pipeline/load-and-modify:latest",  # Replace with actual registry image
        command=[
            "python", "load_and_modify.py",
            "--input_pattern", "reviews.csv",
            "--output_pattern", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "submission_date",
            "--table_name", "JOT_"
        ],
        environment={"DATASET_ID": "2", "DATE_COLUMN": "submission_date", "TABLE_NAME": "JOT_"},
        mounts=[{"bind": "/data", "mode": "rw"}],
        network_mode="bridge",
        retries=1,
    )

    detect_language = DockerOperator(
        task_id="detect_language",
        image="review-pipeline/detect-language:latest",  # Replace with actual registry image
        command=[
            "python", "detect_language.py",
            "--input", "table_data_2.json",
            "--output", "lang_detected_2.json",
            "--text_column", "review_text",
            "--language_code_column", "lang_code"
        ],
        mounts=[{"bind": "/data", "mode": "rw"}],
        network_mode="bridge",
        retries=1,
    )

    analyze_sentiment = DockerOperator(
        task_id="analyze_sentiment",
        image="review-pipeline/sentiment-analysis:latest",  # Replace with actual registry image
        command=[
            "python", "analyze_sentiment.py",
            "--input", "lang_detected_2.json",
            "--output", "sentiment_analyzed_2.json",
            "--model", "distilbert-base-uncased-finetuned-sst-2-english"
        ],
        mounts=[{"bind": "/data", "mode": "rw"}],
        network_mode="bridge",
        retries=1,
    )

    extract_features = DockerOperator(
        task_id="extract_features",
        image="review-pipeline/feature-extraction:latest",  # Replace with actual registry image
        command=[
            "python", "extract_features.py",
            "--input", "sentiment_analyzed_2.json",
            "--output", "column_extended_2.json"
        ],
        mounts=[{"bind": "/data", "mode": "rw"}],
        network_mode="bridge",
        retries=1,
    )

    save_enriched_reviews = DockerOperator(
        task_id="save_enriched_reviews",
        image="review-pipeline/save-enriched:latest",  # Replace with actual registry image
        command=[
            "python", "save_enriched.py",
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv"
        ],
        mounts=[{"bind": "/data", "mode": "rw"}],
        network_mode="bridge",
        retries=1,
    )

    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews