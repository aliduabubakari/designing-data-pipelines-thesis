"""
Keyword Extraction Pipeline DAG
Generates synthetic documents, processes them through cleaning and feature extraction,
validates results, and produces final reports with fan-out/fan-in pattern.
"""

from datetime import datetime, timedelta
from pathlib import Path
import logging
import json
import pandas as pd
import random
import string
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Configuration
PROCESSING_DIR = Path("/tmp/airflow_processing")
RAW_DOCUMENTS_PATH = PROCESSING_DIR / "raw_documents.parquet"
CLEANED_DOCUMENTS_PATH = PROCESSING_DIR / "cleaned_documents.parquet"
PROCESSED_DOCUMENTS_PATH = PROCESSING_DIR / "processed_documents.parquet"
VALIDATION_RESULTS_PATH = PROCESSING_DIR / "validation_results.json"
FINAL_OUTPUT_PATTERN = "final_output_*.csv"

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# DAG definition
with DAG(
    dag_id="de_001_text_processing_keyword_extraction_from_documents",
    description="Keyword extraction from documents with cleaning and validation",
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["text_processing", "keyword_extraction"],
    doc_md="""
    ## Keyword Extraction Pipeline
    Generates synthetic documents, explores raw data, cleans and standardizes,
    extracts keyword features, validates results, and produces final reports.
    Pattern: fan_out_fan_in with parallel exploration branch.
    """,
) as dag:

    def ensure_processing_dir() -> None:
        """Create processing directory if it doesn't exist."""
        PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
        logging.info(f"Processing directory ready: {PROCESSING_DIR}")

    def generate_documents(**context) -> str:
        """
        Generate synthetic document data and save as parquet.
        Returns path to generated file.
        """
        ensure_processing_dir()
        
        # Generate synthetic documents
        num_docs = 100
        documents = []
        doc_ids = []
        
        for i in range(num_docs):
            doc_id = f"DOC_{i:04d}"
            doc_ids.append(doc_id)
            
            # Generate random text with some keywords
            words = random.choices(
                ["machine", "learning", "data", "science", "pipeline", 
                 "extraction", "validation", "report", "analysis", "process"],
                k=random.randint(20, 50)
            )
            # Add some noise words
            noise = [''.join(random.choices(string.ascii_lowercase, k=random.randint(3, 8))) 
                    for _ in range(random.randint(5, 15))]
            all_words = words + noise
            random.shuffle(all_words)
            document = ' '.join(all_words)
            documents.append(document)
        
        # Create DataFrame
        df = pd.DataFrame({
            "doc_id": doc_ids,
            "raw_text": documents,
            "source": "synthetic_generator",
            "generated_at": datetime.now().isoformat()
        })
        
        # Save to parquet
        df.to_parquet(RAW_DOCUMENTS_PATH, index=False)
        logging.info(f"Generated {len(df)} documents at {RAW_DOCUMENTS_PATH}")
        logging.info(f"Sample document: {df.iloc[0]['raw_text'][:100]}...")
        
        return str(RAW_DOCUMENTS_PATH)

    def explore_data(**context) -> Dict[str, Any]:
        """
        Explore and log statistics of raw document data.
        Returns exploration statistics.
        """
        ti = context["ti"]
        raw_path = ti.xcom_pull(task_ids="generate_documents")
        
        if not raw_path:
            raw_path = RAW_DOCUMENTS_PATH
        
        df = pd.read_parquet(raw_path)
        
        # Calculate statistics
        stats = {
            "total_documents": len(df),
            "avg_text_length": df["raw_text"].str.len().mean(),
            "min_text_length": df["raw_text"].str.len().min(),
            "max_text_length": df["raw_text"].str.len().max(),
            "sources": df["source"].value_counts().to_dict(),
            "sample_doc_id": df.iloc[0]["doc_id"],
        }
        
        logging.info("=== Raw Data Exploration ===")
        logging.info(f"Total documents: {stats['total_documents']}")
        logging.info(f"Average text length: {stats['avg_text_length']:.1f} characters")
        logging.info(f"Text length range: {stats['min_text_length']} - {stats['max_text_length']}")
        logging.info(f"Sources: {stats['sources']}")
        
        return stats

    def clean_data(**context) -> str:
        """
        Clean and standardize raw document data.
        Returns path to cleaned file.
        """
        ti = context["ti"]
        raw_path = ti.xcom_pull(task_ids="generate_documents")
        
        if not raw_path:
            raw_path = RAW_DOCUMENTS_PATH
        
        df = pd.read_parquet(raw_path)
        
        # Cleaning operations
        def clean_text(text: str) -> str:
            """Basic text cleaning."""
            if not isinstance(text, str):
                return ""
            # Convert to lowercase
            text = text.lower()
            # Remove extra whitespace
            text = ' '.join(text.split())
            # Remove non-alphanumeric except spaces
            text = ''.join(c if c.isalnum() or c.isspace() else ' ' for c in text)
            return text.strip()
        
        # Apply cleaning
        df["cleaned_text"] = df["raw_text"].apply(clean_text)
        df["word_count"] = df["cleaned_text"].str.split().str.len()
        df["char_count"] = df["cleaned_text"].str.len()
        
        # Select and reorder columns
        cleaned_df = df[[
            "doc_id", 
            "cleaned_text", 
            "word_count", 
            "char_count", 
            "source", 
            "generated_at"
        ]].copy()
        
        # Save cleaned data
        cleaned_df.to_parquet(CLEANED_DOCUMENTS_PATH, index=False)
        logging.info(f"Cleaned {len(cleaned_df)} documents")
        logging.info(f"Sample cleaned text: {cleaned_df.iloc[0]['cleaned_text'][:100]}...")
        logging.info(f"Average word count: {cleaned_df['word_count'].mean():.1f}")
        
        return str(CLEANED_DOCUMENTS_PATH)

    def extract_features(**context) -> str:
        """
        Extract keyword features and document metrics from cleaned data.
        Returns path to processed file with features.
        """
        ti = context["ti"]
        cleaned_path = ti.xcom_pull(task_ids="clean_data")
        
        if not cleaned_path:
            cleaned_path = CLEANED_DOCUMENTS_PATH
        
        df = pd.read_parquet(cleaned_path)
        
        # Define keyword list for feature extraction
        keywords = [
            "machine", "learning", "data", "science", "pipeline",
            "extraction", "validation", "report", "analysis", "process"
        ]
        
        # Extract features
        features = {}
        for keyword in keywords:
            df[f"has_{keyword}"] = df["cleaned_text"].str.contains(keyword, case=False, na=False)
            features[keyword] = df[f"has_{keyword}"].sum()
        
        # Calculate additional metrics
        df["keyword_density"] = df["word_count"] / df["char_count"].clip(lower=1)
        df["unique_keywords"] = df["cleaned_text"].apply(
            lambda x: len([k for k in keywords if k in x.lower()])
        )
        
        # Select final columns
        processed_df = df[[
            "doc_id",
            "cleaned_text",
            "word_count",
            "char_count",
            "keyword_density",
            "unique_keywords"
        ] + [f"has_{kw}" for kw in keywords]].copy()
        
        # Save processed data
        processed_df.to_parquet(PROCESSED_DOCUMENTS_PATH, index=False)
        logging.info(f"Extracted features for {len(processed_df)} documents")
        logging.info("Feature extraction results:")
        for kw, count in features.items():
            logging.info(f"  - {kw}: {count} documents")
        logging.info(f"Average unique keywords per doc: {processed_df['unique_keywords'].mean():.2f}")
        
        return str(PROCESSED_DOCUMENTS_PATH)

    def validate_data(**context) -> Dict[str, Any]:
        """
        Validate processed data against business rules.
        Returns validation results dictionary.
        """
        ti = context["ti"]
        processed_path = ti.xcom_pull(task_ids="extract_features")
        
        if not processed_path:
            processed_path = PROCESSED_DOCUMENTS_PATH
        
        df = pd.read_parquet(processed_path)
        validation_results = {
            "timestamp": datetime.now().isoformat(),
            "total_documents": len(df),
            "checks": {},
            "errors": [],
            "is_valid": True
        }
        
        # Business rule checks
        checks = [
            ("has_documents", len(df) > 0, "Should have at least one document"),
            ("has_cleaned_text", "cleaned_text" in df.columns, "Missing cleaned_text column"),
            ("has_features", any(col.startswith("has_") for col in df.columns), "No keyword features extracted"),
            ("no_null_doc_ids", df["doc_id"].notnull().all(), "Found null document IDs"),
            ("positive_word_counts", (df["word_count"] > 0).all(), "Found documents with zero words"),
            ("reasonable_keyword_density", 
             df["keyword_density"].between(0, 1).all(), 
             "Keyword density out of expected range [0,1]"),
        ]
        
        for check_name, passed, description in checks:
            validation_results["checks"][check_name] = {
                "passed": passed,
                "description": description
            }
            if not passed:
                validation_results["errors"].append(f"{check_name}: {description}")
                validation_results["is_valid"] = False
            logging.info(f"Validation check '{check_name}': {'PASS' if passed else 'FAIL'} - {description}")
        
        # Save validation results
        with open(VALIDATION_RESULTS_PATH, "w") as f:
            json.dump(validation_results, f, indent=2)
        
        logging.info(f"Validation complete. Valid: {validation_results['is_valid']}")
        if validation_results["errors"]:
            logging.warning(f"Validation errors: {validation_results['errors']}")
        
        return validation_results

    def save_and_report(**context) -> str:
        """
        Export final results and generate output report.
        Combines processed data with validation results.
        Returns path to final output file.
        """
        ti = context["ti"]
        processed_path = ti.xcom_pull(task_ids="extract_features")
        validation_results = ti.xcom_pull(task_ids="validate_data")
        
        if not processed_path:
            processed_path = PROCESSED_DOCUMENTS_PATH
        
        df = pd.read_parquet(processed_path)
        
        # Add validation summary to each row
        if validation_results and isinstance(validation_results, dict):
            df["validation_status"] = "PASS" if validation_results.get("is_valid", False) else "FAIL"
            df["validation_errors"] = df.apply(
                lambda x: "; ".join(validation_results.get("errors", [])) 
                if not validation_results.get("is_valid", False) else "", 
                axis=1
            )
        else:
            df["validation_status"] = "UNKNOWN"
            df["validation_errors"] = "Validation results not available"
        
        # Generate timestamped output filename
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_filename = f"final_output_{timestamp}.csv"
        output_path = PROCESSING_DIR / output_filename
        
        # Save final output
        df.to_csv(output_path, index=False)
        
        # Generate summary report
        summary = {
            "generated_at": datetime.now().isoformat(),
            "output_file": str(output_path),
            "total_documents": len(df),
            "valid_documents": (df["validation_status"] == "PASS").sum(),
            "invalid_documents": (df["validation_status"] == "FAIL").sum(),
            "avg_word_count": df["word_count"].mean(),
            "avg_unique_keywords": df["unique_keywords"].mean(),
            "top_keywords": {}
        }
        
        # Find top keywords
        keyword_cols = [col for col in df.columns if col.startswith("has_")]
        for col in keyword_cols:
            keyword = col.replace("has_", "")
            summary["top_keywords"][keyword] = int(df[col].sum())
        
        # Log summary
        logging.info("=== Final Report ===")
        logging.info(f"Output file: {output_path}")
        logging.info(f"Total documents: {summary['total_documents']}")
        logging.info(f"Valid documents: {summary['valid_documents']}")
        logging.info(f"Invalid documents: {summary['invalid_documents']}")
        logging.info(f"Average word count: {summary['avg_word_count']:.1f}")
        logging.info(f"Average unique keywords: {summary['avg_unique_keywords']:.2f}")
        logging.info("Top keywords:")
        for kw, count in sorted(summary["top_keywords"].items(), key=lambda x: x[1], reverse=True)[:5]:
            logging.info(f"  {kw}: {count}")
        
        return str(output_path)

    # Define tasks
    generate_task = PythonOperator(
        task_id="generate_documents",
        python_callable=generate_documents,
        provide_context=True,
    )

    explore_task = PythonOperator(
        task_id="explore_data",
        python_callable=explore_data,
        provide_context=True,
    )

    clean_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
        provide_context=True,
    )

    extract_task = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features,
        provide_context=True,
    )

    validate_task = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
        provide_context=True,
    )

    report_task = PythonOperator(
        task_id="save_and_report",
        python_callable=save_and_report,
        provide_context=True,
    )

    # Define dependencies (fan-out from generate, then fan-in at report)
    # generate_documents -> explore_data (parallel branch)
    # generate_documents -> clean_data (main branch)
    # clean_data -> extract_features
    # extract_features -> validate_data
    # extract_features -> save_and_report (parallel)
    # validate_data -> save_and_report (join)
    
    generate_task >> [explore_task, clean_task]
    clean_task >> extract_task
    extract_task >> [validate_task, report_task]
    validate_task >> report_task