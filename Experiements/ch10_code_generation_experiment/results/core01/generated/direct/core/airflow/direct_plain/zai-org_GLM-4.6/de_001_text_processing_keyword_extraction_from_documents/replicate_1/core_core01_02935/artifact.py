import os
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='de_001_text_processing_keyword_extraction_from_documents',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['text_processing', 'keyword_extraction'],
    description='Generate synthetic documents, clean and standardize them, extract keyword features, validate the processed data, and produce a final report.'
) as dag:
    
    processing_dir = '/tmp/airflow_processing'
    
    def generate_documents(**context):
        """Generate synthetic document data."""
        os.makedirs(processing_dir, exist_ok=True)
        
        # Generate synthetic documents
        documents = []
        for i in range(100):
            documents.append({
                'id': i,
                'text': f'This is sample document number {i}. It contains various keywords and text content.',
                'category': f'category_{i % 5}',
                'timestamp': datetime.now() - timedelta(days=i)
            })
        
        df = pd.DataFrame(documents)
        output_path = os.path.join(processing_dir, 'raw_documents.parquet')
        df.to_parquet(output_path, index=False)
        print(f'Generated {len(documents)} documents to {output_path}')
    
    def explore_data(**context):
        """Log exploration statistics of the raw document data."""
        input_path = os.path.join(processing_dir, 'raw_documents.parquet')
        df = pd.read_parquet(input_path)
        
        print('=== Data Exploration Statistics ===')
        print(f'Total documents: {len(df)}')
        print(f'Categories: {df["category"].value_counts().to_dict()}')
        print(f'Average text length: {df["text"].str.len().mean():.2f}')
        print(f'Date range: {df["timestamp"].min()} to {df["timestamp"].max()}')
        print('Sample documents:')
        print(df.head(3).to_string())
    
    def clean_data(**context):
        """Clean and standardize the raw document data."""
        input_path = os.path.join(processing_dir, 'raw_documents.parquet')
        df = pd.read_parquet(input_path)
        
        # Clean text data
        df['text'] = df['text'].str.lower().str.strip()
        df['text'] = df['text'].str.replace(r'\s+', ' ', regex=True)
        df['text'] = df['text'].str.replace(r'[^\w\s]', '', regex=True)
        
        # Remove empty texts
        df = df[df['text'].str.len() > 0]
        
        # Standardize category names
        df['category'] = df['category'].str.upper()
        
        output_path = os.path.join(processing_dir, 'cleaned_documents.parquet')
        df.to_parquet(output_path, index=False)
        print(f'Cleaned {len(df)} documents to {output_path}')
    
    def extract_features(**context):
        """Extract keyword features and related document metrics from the cleaned dataset."""
        input_path = os.path.join(processing_dir, 'cleaned_documents.parquet')
        df = pd.read_parquet(input_path)
        
        # Extract basic features
        df['word_count'] = df['text'].str.split().str.len()
        df['char_count'] = df['text'].str.len()
        
        # Extract keywords (simple frequency-based approach)
        all_words = ' '.join(df['text']).split()
        word_freq = pd.Series(all_words).value_counts()
        top_keywords = word_freq.head(10).index.tolist()
        
        # Add keyword flags
        for keyword in top_keywords:
            df[f'has_{keyword}'] = df['text'].str.contains(keyword, regex=False).astype(int)
        
        # Add document score based on keywords
        keyword_cols = [f'has_{kw}' for kw in top_keywords]
        df['keyword_score'] = df[keyword_cols].sum(axis=1)
        
        output_path = os.path.join(processing_dir, 'processed_documents.parquet')
        df.to_parquet(output_path, index=False)
        print(f'Extracted features for {len(df)} documents to {output_path}')
        print(f'Top keywords: {top_keywords}')
    
    def validate_data(**context):
        """Validate processed data against business rules."""
        input_path = os.path.join(processing_dir, 'processed_documents.parquet')
        df = pd.read_parquet(input_path)
        
        validation_results = {
            'total_documents': len(df),
            'valid_documents': 0,
            'errors': []
        }
        
        # Validation rules
        if df['word_count'].min() < 5:
            validation_results['errors'].append('Documents with less than 5 words found')
        
        if df['keyword_score'].max() == 0:
            validation_results['errors'].append('No keywords found in any document')
        
        if len(df['category'].unique()) < 2:
            validation_results['errors'].append('Insufficient category diversity')
        
        validation_results['valid_documents'] = len(df) - len(validation_results['errors'])
        
        # Store validation results
        ti = context['task_instance']
        ti.xcom_push(key='validation_results', value=validation_results)
        
        print('=== Validation Results ===')
        print(f'Total documents: {validation_results["total_documents"]}')
        print(f'Valid documents: {validation_results["valid_documents"]}')
        print(f'Errors: {validation_results["errors"]}')
    
    def save_and_report(**context):
        """Export final results and generate the output report."""
        input_path = os.path.join(processing_dir, 'processed_documents.parquet')
        df = pd.read_parquet(input_path)
        
        # Get validation results
        ti = context['task_instance']
        validation_results = ti.xcom_pull(task_ids='validate_data', key='validation_results')
        
        # Prepare final report
        report_data = {
            'document_id': df['id'],
            'category': df['category'],
            'word_count': df['word_count'],
            'keyword_score': df['keyword_score'],
            'processing_timestamp': datetime.now().isoformat()
        }
        
        report_df = pd.DataFrame(report_data)
        
        # Generate output file with timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        output_path = os.path.join(processing_dir, f'final_output_{timestamp}.csv')
        report_df.to_csv(output_path, index=False)
        
        # Generate summary report
        summary_path = os.path.join(processing_dir, f'summary_report_{timestamp}.txt')
        with open(summary_path, 'w') as f:
            f.write('=== Keyword Extraction Pipeline Summary ===\n')
            f.write(f'Processing timestamp: {timestamp}\n')
            f.write(f'Total documents processed: {len(df)}\n')
            f.write(f'Categories: {df["category"].value_counts().to_dict()}\n')
            f.write(f'Average word count: {df["word_count"].mean():.2f}\n')
            f.write(f'Average keyword score: {df["keyword_score"].mean():.2f}\n')
            if validation_results:
                f.write(f'Validation status: {"PASSED" if not validation_results["errors"] else "FAILED"}\n')
                if validation_results["errors"]:
                    f.write(f'Validation errors: {validation_results["errors"]}\n')
        
        print(f'Final report saved to {output_path}')
        print(f'Summary report saved to {summary_path}')
    
    # Define tasks
    task_generate_documents = PythonOperator(
        task_id='generate_documents',
        python_callable=generate_documents
    )
    
    task_explore_data = PythonOperator(
        task_id='explore_data',
        python_callable=explore_data
    )
    
    task_clean_data = PythonOperator(
        task_id='clean_data',
        python_callable=clean_data
    )
    
    task_extract_features = PythonOperator(
        task_id='extract_features',
        python_callable=extract_features
    )
    
    task_validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data
    )
    
    task_save_and_report = PythonOperator(
        task_id='save_and_report',
        python_callable=save_and_report
    )
    
    # Define dependencies
    task_generate_documents >> [task_explore_data, task_clean_data]
    task_clean_data >> task_extract_features
    task_extract_features >> [task_validate_data, task_save_and_report]
    task_validate_data >> task_save_and_report