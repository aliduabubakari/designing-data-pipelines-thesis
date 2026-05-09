from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="multilingual_product_review_pipeline",
    doc_md="""
    ### Multilingual Product Review Analysis Pipeline
    
    Ingest product reviews, detect language, run sentiment analysis, extract features, 
    and save an enriched review dataset.
    """,
    schedule_interval=None,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["data_science", "nlp", "batch"],
    default_args={
        "retries": 1,
        "owner": "data-science-team",
    },
) as dag:
    
    # Step 1: Load and modify reviews
    load_and_modify_reviews = DockerOperator(
        task_id="load_and_modify_reviews",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import pandas as pd
import json
import os

# Load raw reviews
df = pd.read_csv('reviews.csv')

# Format the data
formatted_data = {
    "dataset_id": 2,
    "table_name": "JOT_",
    "date_column": "submission_date",
    "records": df.to_dict('records')
}

# Save formatted data
with open('table_data_2.json', 'w') as f:
    json.dump(formatted_data, f)

print(f"Processed {len(df)} reviews")
            """
        ],
        mounts=[
            {"source": "/opt/airflow/dags/review-data", "target": "/opt/airflow/dags/review-data", "type": "bind"}
        ],
        working_dir="/opt/airflow/dags/review-data",
        do_xcom_push=False,
    )
    
    # Step 2: Detect language
    detect_language = DockerOperator(
        task_id="detect_language",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
from langdetect import detect

# Load formatted data
with open('table_data_2.json', 'r') as f:
    data = json.load(f)

# Detect language for each review
for record in data['records']:
    if 'review_text' in record and record['review_text']:
        try:
            record['detected_language'] = detect(record['review_text'])
        except:
            record['detected_language'] = 'unknown'
    else:
        record['detected_language'] = 'unknown'

# Save language-detected data
with open('lang_detected_2.json', 'w') as f:
    json.dump(data, f)

print(f"Language detection completed for {len(data['records'])} records")
            """
        ],
        mounts=[
            {"source": "/opt/airflow/dags/review-data", "target": "/opt/airflow/dags/review-data", "type": "bind"}
        ],
        working_dir="/opt/airflow/dags/review-data",
        do_xcom_push=False,
    )
    
    # Step 3: Analyze sentiment
    analyze_sentiment = DockerOperator(
        task_id="analyze_sentiment",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
from transformers import pipeline
import torch

# Load language-detected data
with open('lang_detected_2.json', 'r') as f:
    data = json.load(f)

# Initialize sentiment analyzer
sentiment_analyzer = pipeline(
    'sentiment-analysis',
    model='distilbert-base-uncased-finetuned-sst-2-english',
    device=0 if torch.cuda.is_available() else -1
)

# Analyze sentiment for each review
for record in data['records']:
    if 'review_text' in record and record['review_text']:
        try:
            result = sentiment_analyzer(record['review_text'][:512])  # Truncate for model
            record['sentiment_label'] = result[0]['label']
            record['sentiment_score'] = result[0]['score']
        except Exception as e:
            record['sentiment_label'] = 'NEUTRAL'
            record['sentiment_score'] = 0.5
    else:
        record['sentiment_label'] = 'NEUTRAL'
        record['sentiment_score'] = 0.5

# Save sentiment-analyzed data
with open('sentiment_analyzed_2.json', 'w') as f:
    json.dump(data, f)

print(f"Sentiment analysis completed for {len(data['records'])} records")
            """
        ],
        mounts=[
            {"source": "/opt/airflow/dags/review-data", "target": "/opt/airflow/dags/review-data", "type": "bind"}
        ],
        working_dir="/opt/airflow/dags/review-data",
        do_xcom_push=False,
    )
    
    # Step 4: Extract features
    extract_features = DockerOperator(
        task_id="extract_features",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
import re

# Load sentiment-analyzed data
with open('sentiment_analyzed_2.json', 'r') as f:
    data = json.load(f)

# Extract additional features
for record in data['records']:
    # Text length features
    if 'review_text' in record and record['review_text']:
        text = record['review_text']
        record['text_length'] = len(text)
        record['word_count'] = len(text.split())
        record['sentence_count'] = len(re.split(r'[.!?]+', text))
        
        # Extract numeric ratings if present
        rating_match = re.search(r'(\d+)[/ ]?(\d+)?', text)
        if rating_match:
            record['extracted_rating'] = int(rating_match.group(1))
        else:
            record['extracted_rating'] = None
            
        # Check for exclamation marks (excitement)
        record['has_exclamation'] = '!' in text
        
        # Check for question marks (confusion/uncertainty)
        record['has_question'] = '?' in text
    else:
        record['text_length'] = 0
        record['word_count'] = 0
        record['sentence_count'] = 0
        record['extracted_rating'] = None
        record['has_exclamation'] = False
        record['has_question'] = False

# Save feature-extended data
with open('column_extended_2.json', 'w') as f:
    json.dump(data, f)

print(f"Feature extraction completed for {len(data['records'])} records")
            """
        ],
        mounts=[
            {"source": "/opt/airflow/dags/review-data", "target": "/opt/airflow/dags/review-data", "type": "bind"}
        ],
        working_dir="/opt/airflow/dags/review-data",
        do_xcom_push=False,
    )
    
    # Step 5: Save enriched reviews
    save_enriched_reviews = DockerOperator(
        task_id="save_enriched_reviews",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
import pandas as pd

# Load feature-extended data
with open('column_extended_2.json', 'r') as f:
    data = json.load(f)

# Convert to DataFrame and save as CSV
df = pd.DataFrame(data['records'])
df.to_csv('enriched_data_2.csv', index=False)

print(f"Saved enriched dataset with {len(df)} records and {len(df.columns)} columns")
print("Columns:", list(df.columns))
            """
        ],
        mounts=[
            {"source": "/opt/airflow/dags/review-data", "target": "/opt/airflow/dags/review-data", "type": "bind"}
        ],
        working_dir="/opt/airflow/dags/review-data",
        do_xcom_push=False,
    )
    
    # Define task dependencies
    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews