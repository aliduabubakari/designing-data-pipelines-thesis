import logging
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.models.session import Session
from airflow.utils.db import provide_session

# Import Airflow metadata models
from airflow.models import (
    DagRun,
    TaskInstance,
    Log,
    XCom,
    SlaMiss,
    DagModel,
    TaskReschedule,
    TaskFail,
    RenderedTaskInstanceFields,
    ImportError,
    BaseJob,
)

# Constants
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

# Table configuration mapping
TABLE_CONFIGS = {
    "dag_run": {
        "model": DagRun,
        "age_check_column": "start_date",
        "keep_last": 0,
        "keep_last_filters": [DagRun.dag_id == "scheduler"],
        "keep_last_group_by": DagRun.dag_id,
    },
    "task_instance": {
        "model": TaskInstance,
        "age_check_column": "start_date",
        "keep_last": 0,
    },
    "log": {
        "model": Log,
        "age_check_column": "dttm",
        "keep_last": 0,
    },
    "xcom": {
        "model": XCom,
        "age_check_column": "timestamp",
        "keep_last": 0,
    },
    "sla_miss": {
        "model": SlaMiss,
        "age_check_column": "timestamp",
        "keep_last": 0,
    },
    "dag": {
        "model": DagModel,
        "age_check_column": "last_parsed_time",
        "keep_last": 0,
    },
    "task_reschedule": {
        "model": TaskReschedule,
        "age_check_column": "start_date",
        "keep_last": 0,
    },
    "task_fail": {
        "model": TaskFail,
        "age_check_column": "start_date",
        "keep_last": 0,
    },
    "rendered_task_instance_fields": {
        "model": RenderedTaskInstanceFields,
        "age_check_column": "dag_id",
        "keep_last": 0,
    },
    "import_error": {
        "model": ImportError,
        "age_check_column": "timestamp",
        "keep_last": 0,
        "do_not_delete_by_dag_id": True,
    },
    "job": {
        "model": BaseJob,
        "age_check_column": "start_date",
        "keep_last": 0,
    },
}

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def print_configuration(**context: Dict[str, Any]) -> datetime:
    """Load and validate configuration parameters for the cleanup process."""
    logging.info("Loading configuration for database cleanup")
    
    try:
        max_age_days = int(
            Variable.get(
                "airflow_db_cleanup__max_db_entry_age_in_days",
                default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS,
            )
        )
    except (ValueError, TypeError) as e:
        logging.warning(
            f"Invalid value for max_db_entry_age_in_days, using default: {e}"
        )
        max_age_days = DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    
    max_date = datetime.utcnow() - timedelta(days=max_age_days)
    
    logging.info(
        f"Configuration loaded: max_date={max_date.isoformat()}, "
        f"max_age_days={max_age_days}, enable_delete={ENABLE_DELETE}, "
        f"print_deletes={PRINT_DELETES}"
    )
    
    # Push max_date to XCom for downstream tasks
    context["ti"].xcom_push(key="max_date", value=max_date)
    
    return max_date


@provide_session
def cleanup_generic(
    table_name: str,
    age_check_column: str,
    keep_last: int = 0,
    keep_last_filters: list = None,
    keep_last_group_by: Any = None,
    do_not_delete_by_dag_id: bool = False,
    session: Session = None,
    **context: Dict[str, Any],
) -> None:
    """Generic cleanup function for metadata tables."""
    if keep_last_filters is None:
        keep_last_filters = []
    
    max_date = context["ti"].xcom_pull(task_ids="print_configuration", key="max_date")
    if not max_date:
        raise ValueError("max_date not found in XCom from print_configuration task")
    
    model = TABLE_CONFIGS[table_name]["model"]
    logging.info(
        f"Starting cleanup for table {table_name} (model: {model.__name__}), "
        f"max_date={max_date.isoformat()}, age_check_column={age_check_column}"
    )
    
    try:
        # Build base query for records older than max_date
        query = session.query(model).filter(
            getattr(model, age_check_column) < max_date
        )
        
        # Apply keep_last filters if specified
        if keep_last_filters:
            for filter_condition in keep_last_filters:
                query = query.filter(filter_condition)
        
        # Get records to delete
        records_to_delete = query.all()
        total_records = len(records_to_delete)
        
        if total_records == 0:
            logging.info(f"No records to delete in {table_name}")
            return
        
        logging.info(f"Found {total_records} records to delete in {table_name}")
        
        if PRINT_DELETES:
            for record in records_to_delete[:10]:  # Log first 10
                logging.info(f"  Would delete: {record}")
        
        if ENABLE_DELETE:
            # Perform deletion
            if keep_last_group_by:
                # Keep the most recent N records per group
                from sqlalchemy import func
                subquery = (
                    session.query(
                        keep_last_group_by,
                        func.max(getattr(model, age_check_column)).label("max_date"),
                    )
                    .group_by(keep_last_group_by)
                    .subquery()
                )
                
                delete_query = session.query(model).filter(
                    getattr(model, age_check_column) < max_date
                )
                
                for filter_condition in keep_last_filters:
                    delete_query = delete_query.filter(filter_condition)
                
                delete_query = delete_query.filter(
                    ~(
                        (getattr(model, keep_last_group_by.name) == subquery.c[keep_last_group_by.name])
                        & (getattr(model, age_check_column) == subquery.c.max_date)
                    )
                )
                
                deleted = delete_query.delete(synchronize_session=False)
            else:
                # Simple delete all matching records
                deleted = query.delete(synchronize_session=False)
            
            session.commit()
            logging.info(f"Deleted {deleted} records from {table_name}")
        else:
            logging.info(f"Dry run: would delete {total_records} records from {table_name}")
    
    except Exception as e:
        logging.error(f"Error cleaning {table_name}: {e}")
        session.rollback()
        raise


@provide_session
def cleanup_sessions(session: Session = None, **context: Dict[str, Any]) -> None:
    """Clean up expired sessions from the session table."""
    logging.info("Starting cleanup of expired sessions")
    
    try:
        # Delete expired sessions (assuming 'expires' column exists)
        from airflow.models.session import Session as SessionModel
        
        max_date = datetime.utcnow()
        query = session.query(SessionModel).filter(SessionModel.expires < max_date)
        records_to_delete = query.all()
        total_records = len(records_to_delete)
        
        if total_records == 0:
            logging.info("No expired sessions to delete")
            return
        
        logging.info(f"Found {total_records} expired sessions to delete")
        
        if ENABLE_DELETE:
            deleted = query.delete(synchronize_session=False)
            session.commit()
            logging.info(f"Deleted {deleted} expired sessions")
        else:
            logging.info(f"Dry run: would delete {total_records} expired sessions")
    
    except Exception as e:
        logging.error(f"Error cleaning sessions: {e}")
        session.rollback()
        raise


@provide_session
def analyze_query(session: Session = None, **context: Dict[str, Any]) -> None:
    """Run database analyze to update statistics after cleanup operations."""
    logging.info("Running database analyze to update statistics")
    
    try:
        # Get list of cleaned tables
        cleaned_tables = [
            config["model"].__tablename__
            for config in TABLE_CONFIGS.values()
        ]
        cleaned_tables.append("session")
        
        for table_name in cleaned_tables:
            try:
                session.execute(f"ANALYZE {table_name}")
                logging.info(f"Analyzed table: {table_name}")
            except Exception as e:
                logging.warning(f"Could not analyze table {table_name}: {e}")
        
        session.commit()
        logging.info("Database analyze completed")
    
    except Exception as e:
        logging.error(f"Error during analyze: {e}")
        session.rollback()
        raise


with DAG(
    "airflow_db_cleanup",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    start_date=datetime(2021, 1, 1),
    tags=["maintenance", "database", "cleanup"],
    doc_md="""
    ## Airflow Database Cleanup DAG
    
    Periodically cleans out old metadata entries from various Airflow database tables
    to prevent excessive data accumulation in the metadata store.
    
    ### Features
    - Fan-out/fan-in pattern for parallel cleanup operations
    - Configurable retention period via Airflow Variable
    - Safe dry-run mode (set ENABLE_DELETE=False)
    - Optional logging of deleted records
    - Database statistics update after cleanup
    """,
) as dag:
    
    # Configuration loading task
    print_config = PythonOperator(
        task_id="print_configuration",
        python_callable=print_configuration,
        provide_context=True,
    )
    
    # Create cleanup tasks for each table
    cleanup_tasks = []
    
    for table_name, step_name in {
        "dag_run": "cleanup_DagRun",
        "task_instance": "cleanup_TaskInstance",
        "log": "cleanup_Log",
        "xcom": "cleanup_XCom",
        "sla_miss": "cleanup_SlaMiss",
        "dag": "cleanup_DagModel",
        "task_reschedule": "cleanup_TaskReschedule",
        "task_fail": "cleanup_TaskFail",
        "rendered_task_instance_fields": "cleanup_RenderedTaskInstanceFields",
        "import_error": "cleanup_ImportError",
        "job": "cleanup_BaseJob",
    }.items():
        config = TABLE_CONFIGS[table_name]
        op_kwargs = {
            "table_name": table_name,
            "age_check_column": config["age_check_column"],
            "keep_last": config["keep_last"],
        }
        
        # Add optional parameters if they exist
        if "keep_last_filters" in config:
            op_kwargs["keep_last_filters"] = config["keep_last_filters"]
        if "keep_last_group_by" in config:
            op_kwargs["keep_last_group_by"] = config["keep_last_group_by"]
        if "do_not_delete_by_dag_id" in config:
            op_kwargs["do_not_delete_by_dag_id"] = config["do_not_delete_by_dag_id"]
        
        task = PythonOperator(
            task_id=step_name,
            python_callable=cleanup_generic,
            op_kwargs=op_kwargs,
            provide_context=True,
        )
        cleanup_tasks.append(task)
    
    # Session cleanup task
    sessions_task = PythonOperator(
        task_id="cleanup_sessions",
        python_callable=cleanup_sessions,
        provide_context=True,
    )
    cleanup_tasks.append(sessions_task)
    
    # Analyze task
    analyze_task = PythonOperator(
        task_id="analyze_query",
        python_callable=analyze_query,
        provide_context=True,
    )
    
    # Set dependencies: print_config -> all cleanup tasks -> analyze
    print_config >> cleanup_tasks
    for task in cleanup_tasks:
        task >> analyze_task