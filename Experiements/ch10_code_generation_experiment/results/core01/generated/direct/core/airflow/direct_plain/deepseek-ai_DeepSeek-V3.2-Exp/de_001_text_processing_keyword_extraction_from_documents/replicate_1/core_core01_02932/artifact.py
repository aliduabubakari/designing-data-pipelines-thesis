import datetime
import os
import pandas as pd
import numpy as np
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.exceptions import AirflowSkipException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': datetime.timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def generate_documents_func(**kwargs):
    """Generate synthetic document data."""
    import pandas as pd
    import numpy as np
    
    # Create synthetic data
    np.random.seed(42)
    n_docs = 100
    documents = []
    
    for i in range(n_docs):
        doc_id = f"doc_{i:03d}"
        # Generate random text content
        words = ['data', 'processing', 'analysis', 'machine', 'learning', 
                'artificial', 'intelligence', 'pipeline', 'workflow', 'automation',
                'keyword', 'extraction', 'document', 'text', 'natural', 'language']
        content = ' '.join(np.random.choice(words, size=np.random.randint(10, 50)))
        
        # Add some metadata
        metadata = {
            'author': np.random.choice(['author_a', 'author_b', 'author_c']),
            'category': np.random.choice(['technical', 'business', 'research']),
            'length': len(content.split())
        }
        
        documents.append({
            'doc_id': doc_id,
            'content': content,
            'author': metadata['author'],
            'category': metadata['category'],
            'word_count': metadata['length']
        })
    
    # Create DataFrame and save to parquet
    df = pd.DataFrame(documents)
    output_path = '/tmp/airflow_processing/raw_documents.parquet'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_parquet(output_path, index=False)
    
    print(f"Generated {len(documents)} documents and saved to {output_path}")
    return output_path

def explore_data_func(**kwargs):
    """Log exploration statistics of the raw document data."""
    ti = kwargs['ti']
    input_path = '/tmp/airflow_processing/raw_documents.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Log exploration statistics
    print("=" * 50)
    print("RAW DATA EXPLORATION STATISTICS")
    print("=" * 50)
    print(f"Total documents: {len(df)}")
    print(f"Columns: {list(df.columns)}")
    print("\nColumn statistics:")
    for col in df.columns:
        if df[col].dtype == 'object':
            print(f"  {col}: {df[col].nunique()} unique values")
        else:
            print(f"  {col}: min={df[col].min()}, max={df[col].max()}, mean={df[col].mean():.2f}")
    
    print("\nSample documents:")
    for i, row in df.head(3).iterrows():
        print(f"  Doc {row['doc_id']}: {row['content'][:50]}...")
    print("=" * 50)
    
    return f"Explored {len(df)} documents"

def clean_data_func(**kwargs):
    """Clean and standardize the raw document data."""
    input_path = '/tmp/airflow_processing/raw_documents.parquet'
    output_path = '/tmp/airflow_processing/cleaned_documents.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Apply cleaning operations
    print(f"Cleaning {len(df)} documents...")
    
    # 1. Standardize text (lowercase, strip whitespace)
    df['content'] = df['content'].str.lower().str.strip()
    
    # 2. Remove extra whitespace
    df['content'] = df['content'].str.replace(r'\s+', ' ', regex=True)
    
    # 3. Update word count after cleaning
    df['word_count'] = df['content'].str.split().str.len()
    
    # 4. Handle missing values
    df = df.dropna()
    
    # 5. Remove duplicates based on content
    df = df.drop_duplicates(subset=['content'])
    
    # Save cleaned data
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_parquet(output_path, index=False)
    
    print(f"Cleaned {len(df)} documents and saved to {output_path}")
    return output_path

def extract_features_func(**kwargs):
    """Extract keyword features and related document metrics."""
    input_path = '/tmp/airflow_processing/cleaned_documents.parquet'
    output_path = '/tmp/airflow_processing/processed_documents.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    print(f"Extracting features from {len(df)} documents...")
    
    # Define keywords to look for
    keywords = ['data', 'processing', 'analysis', 'machine', 'learning', 
                'artificial', 'intelligence', 'pipeline', 'workflow', 'automation',
                'keyword', 'extraction', 'document', 'text', 'natural', 'language']
    
    # Extract keyword features
    keyword_features = []
    for keyword in keywords:
        feature_name = f"has_{keyword}"
        df[feature_name] = df['content'].str.contains(keyword, case=False).astype(int)
        keyword_features.append(feature_name)
    
    # Calculate keyword density
    df['keyword_count'] = df[keyword_features].sum(axis=1)
    df['keyword_density'] = df['keyword_count'] / df['word_count'].replace(0, 1)
    
    # Extract additional metrics
    df['sentence_count'] = df['content'].str.count(r'[.!?]+')
    df['avg_sentence_length'] = df['word_count'] / df['sentence_count'].replace(0, 1)
    
    # Calculate readability score (simplified)
    df['readability_score'] = 100 - (df['avg_sentence_length'] * 2)
    df['readability_score'] = df['readability_score'].clip(0, 100)
    
    # Save processed data
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_parquet(output_path, index=False)
    
    print(f"Extracted {len(keyword_features)} keyword features and saved to {output_path}")
    return output_path

def validate_data_func(**kwargs):
    """Validate processed data against business rules."""
    input_path = '/tmp/airflow_processing/processed_documents.parquet'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    print(f"Validating {len(df)} processed documents...")
    
    validation_results = {
        'total_documents': len(df),
        'validation_passed': True,
        'validation_errors': [],
        'quality_metrics': {}
    }
    
    # Business rule 1: All documents must have content
    empty_content = df[df['content'].str.strip() == '']
    if len(empty_content) > 0:
        validation_results['validation_passed'] = False
        validation_results['validation_errors'].append(
            f"{len(empty_content)} documents have empty content"
        )
    
    # Business rule 2: Word count must be positive
    invalid_word_count = df[df['word_count'] <= 0]
    if len(invalid_word_count) > 0:
        validation_results['validation_passed'] = False
        validation_results['validation_errors'].append(
            f"{len(invalid_word_count)} documents have invalid word count"
        )
    
    # Business rule 3: Readability score must be between 0 and 100
    invalid_readability = df[(df['readability_score'] < 0) | (df['readability_score'] > 100)]
    if len(invalid_readability) > 0:
        validation_results['validation_passed'] = False
        validation_results['validation_errors'].append(
            f"{len(invalid_readability)} documents have invalid readability scores"
        )
    
    # Calculate quality metrics
    validation_results['quality_metrics'] = {
        'avg_word_count': df['word_count'].mean(),
        'avg_keyword_density': df['keyword_density'].mean(),
        'avg_readability_score': df['readability_score'].mean(),
        'documents_with_keywords': df['keyword_count'].gt(0).sum(),
        'validation_timestamp': datetime.datetime.now().isoformat()
    }
    
    print(f"Validation {'PASSED' if validation_results['validation_passed'] else 'FAILED'}")
    print(f"Quality metrics: {validation_results['quality_metrics']}")
    
    if validation_results['validation_errors']:
        print(f"Validation errors: {validation_results['validation_errors']}")
    
    # Push validation results to XCom
    kwargs['ti'].xcom_push(key='validation_results', value=validation_results)
    
    return validation_results

def save_and_report_func(**kwargs):
    """Export final results and generate the output report."""
    ti = kwargs['ti']
    
    # Get input data
    input_path = '/tmp/airflow_processing/processed_documents.parquet'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_parquet(input_path)
    
    # Get validation results from XCom
    validation_results = ti.xcom_pull(task_ids='validate_data', key='validation_results')
    
    if not validation_results:
        raise ValueError("Validation results not found")
    
    print(f"Saving final results for {len(df)} documents...")
    
    # Create timestamp for filename
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # Save final CSV output
    output_path = f'/tmp/airflow_processing/final_output_{timestamp}.csv'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Select key columns for final output
    output_columns = ['doc_id', 'author', 'category', 'word_count', 
                     'keyword_count', 'keyword_density', 'readability_score']
    
    # Add keyword presence columns
    keyword_cols = [col for col in df.columns if col.startswith('has_')]
    output_columns.extend(keyword_cols[:5])  # Include first 5 keyword columns
    
    final_df = df[output_columns]
    final_df.to_csv(output_path, index=False)
    
    # Generate report
    report_path = f'/tmp/airflow_processing/final_report_{timestamp}.txt'
    with open(report_path, 'w') as f:
        f.write("=" * 60 + "\n")
        f.write("KEYWORD EXTRACTION PIPELINE - FINAL REPORT\n")
        f.write("=" * 60 + "\n\n")
        
        f.write(f"Report generated: {datetime.datetime.now().isoformat()}\n")
        f.write(f"Total documents processed: {len(df)}\n")
        f.write(f"Output file: {output_path}\n\n")
        
        f.write("VALIDATION RESULTS:\n")
        f.write("-" * 40 + "\n")
        f.write(f"Validation passed: {validation_results['validation_passed']}\n")
        f.write(f"Total documents: {validation_results['total_documents']}\n")
        
        if validation_results['validation_errors']:
            f.write("\nValidation errors:\n")
            for error in validation_results['validation_errors']:
                f.write(f"  - {error}\n")
        
        f.write("\nQUALITY METRICS:\n")
        f.write("-" * 40 + "\n")
        for metric, value in validation_results['quality_metrics'].items():
            if isinstance(value, float):
                f.write(f"{metric}: {value:.2f}\n")
            else:
                f.write(f"{metric}: {value}\n")
        
        f.write("\nDOCUMENT STATISTICS:\n")
        f.write("-" * 40 + "\n")
        f.write(f"Average word count: {df['word_count'].mean():.1f}\n")
        f.write(f"Average keyword density: {df['keyword_density'].mean():.3f}\n")
        f.write(f"Average readability score: {df['readability_score'].mean():.1f}\n")
        f.write(f"Documents with keywords: {df['keyword_count'].gt(0).sum()}\n")
        
        f.write("\nTOP KEYWORDS:\n")
        f.write("-" * 40 + "\n")
        keyword_stats = {}
        for keyword_col in keyword_cols:
            keyword = keyword_col.replace('has_', '')
            count = df[keyword_col].sum()
            keyword_stats[keyword] = count
        
        # Sort by frequency
        sorted_keywords = sorted(keyword_stats.items(), key=lambda x: x[1], reverse=True)
        for keyword, count in sorted_keywords[:10]:
            f.write(f"{keyword}: {count} documents ({count/len(df)*100:.1f}%)\n")
    
    print(f"Final output saved to: {output_path}")
    print(f"Report generated at: {report_path}")
    print(f"Validation status: {'PASSED' if validation_results['validation_passed'] else 'FAILED'}")
    
    return output_path

with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    description='Keyword extraction pipeline for document processing',
    schedule_interval=None,
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    tags=['text_processing', 'keyword_extraction', 'batch'],
) as dag:
    
    # Start task
    start = EmptyOperator(task_id='start')
    
    # Generate documents
    generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents_func,
        retries=1,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Explore data (analytical branch)
    explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data_func,
        retries=1,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Clean data
    clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data_func,
        retries=1,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Wait for cleaned data file
    wait_for_cleaned_data = FileSensor(
        task_id='wait_for_cleaned_data',
        filepath='/tmp/airflow_processing/cleaned_documents.parquet',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    # Extract features
    extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features_func,
        retries=1,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Wait for processed data file
    wait_for_processed_data = FileSensor(
        task_id='wait_for_processed_data',
        filepath='/tmp/airflow_processing/processed_documents.parquet',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    # Validate data
    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data_func,
        retries=1,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Save and report
    save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report_func,
        retries=1,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # End task
    end = EmptyOperator(task_id='end')
    
    # Set up dependencies
    start >> generate_documents
    
    # Fan-out: generate_documents triggers both explore_data and clean_data
    generate_documents >> explore_data
    generate_documents >> clean_data
    
    # Clean data triggers feature extraction via file sensor
    clean_data >> wait_for_cleaned_data >> extract_features
    
    # Feature extraction triggers validation via file sensor
    extract_features >> wait_for_processed_data >> validate_data
    
    # Both extract_features and validate_data trigger save_and_report
    extract_features >> save_and_report
    validate_data >> save_and_report
    
    # Save and report triggers end
    save_and_report >> end