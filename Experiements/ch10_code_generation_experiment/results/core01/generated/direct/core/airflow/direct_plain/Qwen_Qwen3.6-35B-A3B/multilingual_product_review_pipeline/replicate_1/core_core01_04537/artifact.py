from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime

default_args = {
    "owner": "data_science_team",
    "retries": 1,
}

with DAG(
    dag_id="multilingual_product_review_pipeline",
    dag_display_name="Multilingual Product Review Analysis v1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=["data_science", "nlp", "batch"],
) as dag:

    load_and_modify_reviews = DockerOperator(
        task_id="load_and_modify_reviews",
        image="registry.example.com/review-pipeline/load:latest",
        command=[
            "python", "ingest.py",
            "--input", "reviews.csv",
            "--output", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "submission_date",
            "--table_name", "JOT_"
        ],
        volumes={"/opt/review-data": {"bind": "/data", "mode": "rw"}},
        working_dir="/data",
        network_mode="bridge",
        api_version="auto",
    )

    detect_language = DockerOperator(
        task_id="detect_language",
        image="registry.example.com/review-pipeline/detect-lang:latest",
        command=[
            "python", "detect_lang.py",
            "--input", "table_data_2.json",
            "--output", "lang_detected_2.json"
        ],
        volumes={"/opt/review-data": {"bind": "/data", "mode": "rw"}},
        working_dir="/data",
        network_mode="bridge",
        api_version="auto",
    )

    analyze_sentiment = DockerOperator(
        task_id="analyze_sentiment",
        image="registry.example.com/review-pipeline/sentiment:latest",
        command=[
            "python", "sentiment.py",
            "--input", "lang_detected_2.json",
            "--output", "sentiment_analyzed_2.json",
            "--model", "distilbert-base-uncased-finetuned-sst-2-english"
        ],
        volumes={"/opt/review-data": {"bind": "/data", "mode": "rw"}},
        working_dir="/data",
        network_mode="bridge",
        api_version="auto",
    )

    extract_features = DockerOperator(
        task_id="extract_features",
        image="registry.example.com/review-pipeline/features:latest",
        command=[
            "python", "extract_features.py",
            "--input", "sentiment_analyzed_2.json",
            "--output", "column_extended_2.json"
        ],
        volumes={"/opt/review-data": {"bind": "/data", "mode": "rw"}},
        working_dir="/data",
        network_mode="bridge",
        api_version="auto",
    )

    save_enriched_reviews = DockerOperator(
        task_id="save_enriched_reviews",
        image="registry.example.com/review-pipeline/save:latest",
        command=[
            "python", "save.py",
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv"
        ],
        volumes={"/opt/review-data": {"bind": "/data", "mode": "rw"}},
        working_dir="/data",
        network_mode="bridge",
        api_version="auto",
    )

    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews