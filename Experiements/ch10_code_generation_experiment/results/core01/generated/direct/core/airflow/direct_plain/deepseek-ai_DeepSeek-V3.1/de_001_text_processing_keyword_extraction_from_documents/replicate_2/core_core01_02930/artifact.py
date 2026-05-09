import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_documents():
    import pandas as pd
    import numpy as np
    
    # Generate synthetic document data
    np.random.seed(42)
    n_docs = 100
    documents = []
    
    for i in range(n_docs):
        doc_id = f"doc_{i:03d}"
        content = f"Document {i} contains important keywords like data, processing, analysis, and machine learning."
        category = np.random.choice(['technical', 'business', 'scientific'], p=[0.5, 0.3, 0.2])
        length = len(content.split())
        
        documents.append({
            'doc_id': doc_id,
            'content': content,
            'category': category,
            'word_count': length
        })
    
    df = pd.DataFrame(documents)
    os.makedirs('/tmp/airflow_processing', exist_ok=True)
    df.to_parquet('/tmp/airflow_processing/raw_documents.parquet')
    print(f"Generated {len(documents)} documents")

def explore_data():
    import pandas as pd
    
    df = pd.read_parquet('/tmp/airflow_processing/raw_documents.parquet')
    
    print("=== RAW DATA EXPLORATION ===")
    print(f"Total documents: {len(df)}")
    print(f"Categories: {df['category'].value_counts().to_dict()}")
    print(f"Word count stats:")
    print(f"  Min: {df['word_count'].min()}")
    print(f"  Max: {df['word_count'].max()}")
    print(f"  Mean: {df['word_count'].mean():.2f}")
    print(f"  Std: {df['word_count'].std():.2f}")

def clean_data():
    import pandas as pd
    import re
    
    df = pd.read_parquet('/tmp/airflow_processing/raw_documents.parquet')
    
    # Basic cleaning operations
    df['content'] = df['content'].str.lower()
    df['content'] = df['content'].apply(lambda x: re.sub(r'[^\w\s]', '', x))
    df['content'] = df['content'].str.strip()
    
    # Remove empty documents
    df = df[df['content'].str.len() > 0]
    
    df.to_parquet('/tmp/airflow_processing/cleaned_documents.parquet')
    print(f"Cleaned {len(df)} documents")

def extract_features():
    import pandas as pd
    from sklearn.feature_extraction.text import TfidfVectorizer
    
    df = pd.read_parquet('/tmp/airflow_processing/cleaned_documents.parquet')
    
    # Extract keywords using TF-IDF
    vectorizer = TfidfVectorizer(max_features=20, stop_words='english')
    tfidf_matrix = vectorizer.fit_transform(df['content'])
    
    # Get top keywords for each document
    feature_names = vectorizer.get_feature_names_out()
    keywords_list = []
    
    for i in range(len(df)):
        feature_index = tfidf_matrix[i, :].nonzero()[1]
        tfidf_scores = zip(feature_index, [tfidf_matrix[i, x] for x in feature_index])
        sorted_features = sorted(tfidf_scores, key=lambda x: x[1], reverse=True)
        top_keywords = [feature_names[i] for i, score in sorted_features[:5]]
        keywords_list.append(', '.join(top_keywords))
    
    df['keywords'] = keywords_list
    df['keyword_count'] = df['keywords'].apply(lambda x: len(x.split(', ')))
    
    df.to_parquet('/tmp/airflow_processing/processed_documents.parquet')
    print(f"Extracted features for {len(df)} documents")

def validate_data():
    import pandas as pd
    
    df = pd.read_parquet('/tmp/airflow_processing/processed_documents.parquet')
    
    validation_results = {
        'total_documents': len(df),
        'documents_with_keywords': len(df[df['keyword_count'] > 0]),
        'avg_keywords_per_doc': df['keyword_count'].mean(),
        'validation_passed': len(df) > 0 and df['keyword_count'].mean() > 0
    }
    
    print("=== VALIDATION RESULTS ===")
    for key, value in validation_results.items():
        print(f"{key}: {value}")
    
    return validation_results

def save_and_report(ti):
    import pandas as pd
    from datetime import datetime
    
    validation_results = ti.xcom_pull(task_ids='validate_data')
    df = pd.read_parquet('/tmp/airflow_processing/processed_documents.parquet')
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_path = f'/tmp/airflow_processing/final_output_{timestamp}.csv'
    
    # Save final results
    df.to_csv(output_path, index=False)
    
    # Generate report
    report_content = f"""
    KEYWORD EXTRACTION PIPELINE REPORT
    ==================================
    Generated: {timestamp}
    Total documents processed: {validation_results['total_documents']}
    Documents with keywords: {validation_results['documents_with_keywords']}
    Average keywords per document: {validation_results['avg_keywords_per_doc']:.2f}
    Validation status: {'PASSED' if validation_results['validation_passed'] else 'FAILED'}
    
    Output file: {output_path}
    """
    
    print(report_content)
    return output_path

with DAG(
    'de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword extraction pipeline for document processing',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['text_processing', 'keyword_extraction'],
) as dag:

    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end')

    generate_documents_task = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents,
    )

    explore_data_task = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data,
    )

    clean_data_task = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data,
    )

    extract_features_task = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features,
    )

    validate_data_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )

    save_and_report_task = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report,
    )

    # Set up dependencies
    start >> generate_documents_task
    
    generate_documents_task >> explore_data_task
    generate_documents_task >> clean_data_task
    
    clean_data_task >> extract_features_task
    
    extract_features_task >> validate_data_task
    extract_features_task >> save_and_report_task
    
    validate_data_task >> save_and_report_task
    
    save_and_report_task >> end