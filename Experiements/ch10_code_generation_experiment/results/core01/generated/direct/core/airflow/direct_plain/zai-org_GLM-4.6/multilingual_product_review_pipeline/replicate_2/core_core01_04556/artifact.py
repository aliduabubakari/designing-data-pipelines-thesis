from datetime import datetime
from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
}

with DAG(
    dag_id='multilingual_product_review_pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Ingest product reviews, detect language, run sentiment analysis, extract features, and save an enriched review dataset',
    tags=['data_science', 'nlp', 'batch'],
) as dag:
    
    load_and_modify_reviews = DockerOperator(
        task_id='load_and_modify_reviews',
        image='python:3.9-slim',
        command=[
            'python', '-c',
            '''
import pandas as pd
import json
import os

# Load reviews.csv
input_path = "/data/reviews.csv"
if not os.path.exists(input_path):
    raise FileNotFoundError(f"Input file {input_path} not found")

df = pd.read_csv(input_path)

# Add date column if not exists
if "submission_date" not in df.columns:
    df["submission_date"] = pd.Timestamp.now().strftime("%Y-%m-%d")

# Format the data
records = df.to_dict("records")

# Save as table_data_2.json
output_path = "/data/table_data_2.json"
with open(output_path, "w") as f:
    json.dump(records, f)

print(f"Successfully processed {len(records)} records")
            '''
        ],
        mounts=[
            {
                'source': '/tmp/review-data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    detect_language = DockerOperator(
        task_id='detect_language',
        image='python:3.9-slim',
        command=[
            'python', '-c',
            '''
import json
import os
from langdetect import detect

# Load input data
input_path = "/data/table_data_2.json"
if not os.path.exists(input_path):
    raise FileNotFoundError(f"Input file {input_path} not found")

with open(input_path, "r") as f:
    records = json.load(f)

# Detect language for each record
for record in records:
    text = record.get("text", record.get("review_text", ""))
    if text:
        try:
            record["language_code"] = detect(text)
        except:
            record["language_code"] = "unknown"
    else:
        record["language_code"] = "unknown"

# Save output
output_path = "/data/lang_detected_2.json"
with open(output_path, "w") as f:
    json.dump(records, f)

print(f"Language detection completed for {len(records)} records")
            '''
        ],
        mounts=[
            {
                'source': '/tmp/review-data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    analyze_sentiment = DockerOperator(
        task_id='analyze_sentiment',
        image='python:3.9-slim',
        command=[
            'python', '-c',
            '''
import json
import os
from transformers import pipeline

# Load input data
input_path = "/data/lang_detected_2.json"
if not os.path.exists(input_path):
    raise FileNotFoundError(f"Input file {input_path} not found")

with open(input_path, "r") as f:
    records = json.load(f)

# Initialize sentiment analyzer
sentiment_analyzer = pipeline(
    "sentiment-analysis",
    model="distilbert-base-uncased-finetuned-sst-2-english"
)

# Analyze sentiment for each record
for record in records:
    text = record.get("text", record.get("review_text", ""))
    if text:
        try:
            result = sentiment_analyzer(text[:512])[0]  # Limit text length
            record["sentiment_label"] = result["label"]
            record["sentiment_score"] = result["score"]
        except Exception as e:
            record["sentiment_label"] = "NEUTRAL"
            record["sentiment_score"] = 0.5
    else:
        record["sentiment_label"] = "NEUTRAL"
        record["sentiment_score"] = 0.5

# Save output
output_path = "/data/sentiment_analyzed_2.json"
with open(output_path, "w") as f:
    json.dump(records, f)

print(f"Sentiment analysis completed for {len(records)} records")
            '''
        ],
        mounts=[
            {
                'source': '/tmp/review-data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    extract_features = DockerOperator(
        task_id='extract_features',
        image='python:3.9-slim',
        command=[
            'python', '-c',
            '''
import json
import os
import re

# Load input data
input_path = "/data/sentiment_analyzed_2.json"
if not os.path.exists(input_path):
    raise FileNotFoundError(f"Input file {input_path} not found")

with open(input_path, "r") as f:
    records = json.load(f)

# Extract features for each record
for record in records:
    text = record.get("text", record.get("review_text", ""))
    
    # Text length
    record["text_length"] = len(text) if text else 0
    
    # Word count
    words = text.split() if text else []
    record["word_count"] = len(words)
    
    # Contains numbers
    record["contains_numbers"] = bool(re.search(r'\d', text)) if text else False
    
    # Contains uppercase
    record["contains_uppercase"] = any(c.isupper() for c in text) if text else False
    
    # Exclamation count
    record["exclamation_count"] = text.count('!') if text else 0
    
    # Question count
    record["question_count"] = text.count('?') if text else 0

# Save output
output_path = "/data/column_extended_2.json"
with open(output_path, "w") as f:
    json.dump(records, f)

print(f"Feature extraction completed for {len(records)} records")
            '''
        ],
        mounts=[
            {
                'source': '/tmp/review-data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    save_enriched_reviews = DockerOperator(
        task_id='save_enriched_reviews',
        image='python:3.9-slim',
        command=[
            'python', '-c',
            '''
import json
import pandas as pd
import os

# Load input data
input_path = "/data/column_extended_2.json"
if not os.path.exists(input_path):
    raise FileNotFoundError(f"Input file {input_path} not found")

with open(input_path, "r") as f:
    records = json.load(f)

# Convert to DataFrame and save as CSV
df = pd.DataFrame(records)
output_path = "/data/enriched_data_2.csv"
df.to_csv(output_path, index=False)

print(f"Successfully saved enriched dataset with {len(df)} rows and {len(df.columns)} columns")
            '''
        ],
        mounts=[
            {
                'source': '/tmp/review-data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )

    # Define dependencies
    load_and_modify_reviews >> detect_language >> analyze_sentiment >> extract_features >> save_enriched_reviews