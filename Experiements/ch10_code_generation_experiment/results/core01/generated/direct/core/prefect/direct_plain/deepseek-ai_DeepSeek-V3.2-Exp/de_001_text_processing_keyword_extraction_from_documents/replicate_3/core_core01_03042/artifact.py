import pandas as pd
import numpy as np
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, Any
import json

from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.logging import get_run_logger

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = get_run_logger()

# Constants
PROCESSING_DIR = Path("/tmp/airflow_processing")
RAW_DOCUMENTS_PATH = PROCESSING_DIR / "raw_documents.parquet"
CLEANED_DOCUMENTS_PATH = PROCESSING_DIR / "cleaned_documents.parquet"
PROCESSED_DOCUMENTS_PATH = PROCESSING_DIR / "processed_documents.parquet"

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def generate_documents() -> Path:
    """Generate synthetic document data."""
    logger.info("Generating synthetic documents...")
    
    # Create processing directory if it doesn't exist
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    
    # Generate synthetic data
    np.random.seed(42)
    n_documents = 100
    documents = []
    
    for i in range(n_documents):
        doc = {
            "doc_id": f"doc_{i:03d}",
            "title": f"Document Title {i}",
            "content": f"This is the content of document {i}. " * np.random.randint(3, 10),
            "author": f"Author_{np.random.choice(['A', 'B', 'C', 'D'])}",
            "category": np.random.choice(["Technical", "Business", "Scientific", "General"]),
            "word_count": np.random.randint(100, 2000),
            "created_date": datetime.now().strftime("%Y-%m-%d"),
            "quality_score": np.random.uniform(0.5, 1.0)
        }
        documents.append(doc)
    
    # Convert to DataFrame and save
    df = pd.DataFrame(documents)
    df.to_parquet(RAW_DOCUMENTS_PATH)
    
    logger.info(f"Generated {len(documents)} documents and saved to {RAW_DOCUMENTS_PATH}")
    return RAW_DOCUMENTS_PATH

@task(retries=1, retry_delay_seconds=300)
def explore_data(raw_documents_path: Path) -> Dict[str, Any]:
    """Log exploration statistics of the raw document data."""
    logger.info("Exploring raw document data...")
    
    # Load data
    df = pd.read_parquet(raw_documents_path)
    
    # Calculate statistics
    stats = {
        "total_documents": len(df),
        "unique_authors": df["author"].nunique(),
        "categories": df["category"].value_counts().to_dict(),
        "avg_word_count": df["word_count"].mean(),
        "min_word_count": df["word_count"].min(),
        "max_word_count": df["word_count"].max(),
        "avg_quality_score": df["quality_score"].mean(),
        "columns": list(df.columns)
    }
    
    # Log statistics
    logger.info(f"Exploration Statistics:")
    logger.info(f"  Total documents: {stats['total_documents']}")
    logger.info(f"  Unique authors: {stats['unique_authors']}")
    logger.info(f"  Categories: {stats['categories']}")
    logger.info(f"  Average word count: {stats['avg_word_count']:.2f}")
    logger.info(f"  Quality score range: {stats['avg_quality_score']:.3f}")
    
    return stats

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def clean_data(raw_documents_path: Path) -> Path:
    """Clean and standardize the raw document data."""
    logger.info("Cleaning document data...")
    
    # Load data
    df = pd.read_parquet(raw_documents_path)
    
    # Cleaning operations
    # 1. Remove duplicates
    df = df.drop_duplicates(subset=["doc_id"])
    
    # 2. Standardize text columns
    df["title"] = df["title"].str.strip()
    df["content"] = df["content"].str.strip()
    df["author"] = df["author"].str.strip().str.title()
    df["category"] = df["category"].str.strip().str.title()
    
    # 3. Handle missing values
    df["content"] = df["content"].fillna("")
    df["word_count"] = df["word_count"].fillna(0)
    df["quality_score"] = df["quality_score"].fillna(df["quality_score"].mean())
    
    # 4. Filter out low quality documents
    df = df[df["quality_score"] >= 0.3]
    
    # 5. Add cleaned flag
    df["cleaned"] = True
    
    # Save cleaned data
    df.to_parquet(CLEANED_DOCUMENTS_PATH)
    
    logger.info(f"Cleaned {len(df)} documents and saved to {CLEANED_DOCUMENTS_PATH}")
    return CLEANED_DOCUMENTS_PATH

@task(retries=1, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def extract_features(cleaned_documents_path: Path) -> Path:
    """Extract keyword features and related document metrics from the cleaned dataset."""
    logger.info("Extracting features from cleaned documents...")
    
    # Load cleaned data
    df = pd.read_parquet(cleaned_documents_path)
    
    # Feature extraction
    # 1. Extract basic text features
    df["char_count"] = df["content"].str.len()
    df["sentence_count"] = df["content"].str.split("[.!?]").str.len()
    df["avg_word_length"] = df["content"].str.split().apply(
        lambda words: np.mean([len(w) for w in words]) if words else 0
    )
    
    # 2. Extract keyword features (simplified)
    keywords = ["document", "content", "data", "analysis", "report", "study", "research"]
    
    for keyword in keywords:
        df[f"contains_{keyword}"] = df["content"].str.contains(keyword, case=False).astype(int)
    
    # 3. Calculate keyword density
    total_keywords = sum(df[f"contains_{keyword}"] for keyword in keywords)
    df["keyword_density"] = total_keywords / df["word_count"].replace(0, 1)
    
    # 4. Extract readability score (simplified)
    df["readability_score"] = 100 - (df["avg_word_length"] * 10 + df["sentence_count"] * 0.5)
    df["readability_score"] = df["readability_score"].clip(0, 100)
    
    # 5. Add feature extraction timestamp
    df["features_extracted_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # Save processed data
    df.to_parquet(PROCESSED_DOCUMENTS_PATH)
    
    logger.info(f"Extracted features for {len(df)} documents and saved to {PROCESSED_DOCUMENTS_PATH}")
    return PROCESSED_DOCUMENTS_PATH

@task(retries=1, retry_delay_seconds=300)
def validate_data(processed_documents_path: Path) -> Dict[str, Any]:
    """Validate processed data against business rules."""
    logger.info("Validating processed data...")
    
    # Load processed data
    df = pd.read_parquet(processed_documents_path)
    
    # Validation rules
    validation_results = {
        "total_documents": len(df),
        "passed_validation": True,
        "validation_checks": {},
        "errors": []
    }
    
    # Check 1: All documents must have positive word count
    invalid_word_count = df[df["word_count"] <= 0]
    if len(invalid_word_count) > 0:
        validation_results["validation_checks"]["word_count_check"] = False
        validation_results["errors"].append(f"{len(invalid_word_count)} documents have non-positive word count")
    else:
        validation_results["validation_checks"]["word_count_check"] = True
    
    # Check 2: Quality score must be between 0 and 1
    invalid_quality = df[(df["quality_score"] < 0) | (df["quality_score"] > 1)]
    if len(invalid_quality) > 0:
        validation_results["validation_checks"]["quality_score_check"] = False
        validation_results["errors"].append(f"{len(invalid_quality)} documents have invalid quality scores")
    else:
        validation_results["validation_checks"]["quality_score_check"] = True
    
    # Check 3: Readability score must be between 0 and 100
    invalid_readability = df[(df["readability_score"] < 0) | (df["readability_score"] > 100)]
    if len(invalid_readability) > 0:
        validation_results["validation_checks"]["readability_check"] = False
        validation_results["errors"].append(f"{len(invalid_readability)} documents have invalid readability scores")
    else:
        validation_results["validation_checks"]["readability_check"] = True
    
    # Check 4: All required columns must be present
    required_columns = ["doc_id", "title", "content", "word_count", "quality_score"]
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        validation_results["validation_checks"]["required_columns_check"] = False
        validation_results["errors"].append(f"Missing required columns: {missing_columns}")
    else:
        validation_results["validation_checks"]["required_columns_check"] = True
    
    # Overall validation result
    all_passed = all(validation_results["validation_checks"].values())
    validation_results["passed_validation"] = all_passed
    
    if all_passed:
        logger.info("All validation checks passed!")
    else:
        logger.warning(f"Validation failed with errors: {validation_results['errors']}")
    
    return validation_results

@task
def save_and_report(processed_documents_path: Path, validation_results: Dict[str, Any]) -> Path:
    """Export final results and generate the output report."""
    logger.info("Saving final results and generating report...")
    
    # Load processed data
    df = pd.read_parquet(processed_documents_path)
    
    # Generate timestamp for filename
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_path = PROCESSING_DIR / f"final_output_{timestamp}.csv"
    
    # Save final results to CSV
    df.to_csv(output_path, index=False)
    
    # Generate report
    report_data = {
        "pipeline_execution": {
            "timestamp": timestamp,
            "total_documents_processed": len(df),
            "output_file": str(output_path)
        },
        "validation_summary": validation_results,
        "document_statistics": {
            "categories": df["category"].value_counts().to_dict(),
            "avg_word_count": float(df["word_count"].mean()),
            "avg_quality_score": float(df["quality_score"].mean()),
            "avg_readability_score": float(df["readability_score"].mean()),
            "avg_keyword_density": float(df["keyword_density"].mean())
        }
    }
    
    # Save report as JSON
    report_path = PROCESSING_DIR / f"pipeline_report_{timestamp}.json"
    with open(report_path, "w") as f:
        json.dump(report_data, f, indent=2)
    
    logger.info(f"Final output saved to: {output_path}")
    logger.info(f"Pipeline report saved to: {report_path}")
    logger.info(f"Validation passed: {validation_results['passed_validation']}")
    
    return output_path

@flow(name="keyword_extraction_pipeline", retries=1, retry_delay_seconds=300)
def keyword_extraction_pipeline():
    """Main flow for keyword extraction pipeline."""
    logger.info("Starting keyword extraction pipeline...")
    
    # Step 1: Generate documents
    raw_docs_path = generate_documents()
    
    # Step 2: Parallel execution of exploration and cleaning
    explore_future = explore_data.submit(raw_docs_path)
    cleaned_docs_path = clean_data.submit(raw_docs_path)
    
    # Wait for cleaning to complete before feature extraction
    cleaned_docs_path_result = cleaned_docs_path.result()
    
    # Step 3: Extract features
    processed_docs_path = extract_features.submit(cleaned_docs_path_result)
    processed_docs_path_result = processed_docs_path.result()
    
    # Step 4: Validate data
    validation_results = validate_data.submit(processed_docs_path_result)
    validation_results_result = validation_results.result()
    
    # Step 5: Save and report (depends on both features and validation)
    final_output = save_and_report.submit(processed_docs_path_result, validation_results_result)
    
    # Wait for all tasks to complete
    explore_future.result()
    final_output.result()
    
    logger.info("Keyword extraction pipeline completed successfully!")

if __name__ == "__main__":
    # Schedule deployment would be configured here if needed
    # Example: @flow(schedule=CronSchedule(cron="0 0 * * *"))
    keyword_extraction_pipeline()