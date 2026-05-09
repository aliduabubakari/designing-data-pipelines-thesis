import asyncio
import time
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

import requests
from prefect import flow, task
from prefect_dbt import DbtCoreOperation
from prefect_sqlalchemy import SqlAlchemyConnector


@task(retries=0)
def get_load_id() -> str:
    """
    Generate load identifier for the session.
    """
    # Generate a timestamp-based load ID
    load_id = f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    print(f"Generated load_id: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str) -> Dict[str, Any]:
    """
    Register workflow session in metadata system.
    """
    # In a real implementation, this would register in a metadata database
    print(f"Registering workflow session with load_id: {load_id}")
    return {"status": "registered", "load_id": load_id, "timestamp": datetime.now()}


@task(retries=0)
def end(load_id: str) -> Dict[str, Any]:
    """
    Finalize workflow session with success status.
    """
    # In a real implementation, this would update workflow status in metadata
    print(f"Finalizing workflow session with load_id: {load_id}")
    return {"status": "completed", "load_id": load_id, "timestamp": datetime.now()}


@task
def wait_for_l2_full_load() -> bool:
    """
    Wait for L1 to L2 data load completion flag.
    Uses polling mechanism to check database flag.
    """
    poke_interval = 60  # seconds
    
    while True:
        try:
            # Connect to DWH database
            with SqlAlchemyConnector.load("dwh-database") as connector:
                result = connector.execute(
                    "SELECT * FROM md.dwh_flag WHERE flag_cd = 'l1_to_l2_load_successfull' "
                    "AND bussines_date = CURRENT_DATE - INTERVAL '1 day'"
                )
                
                if result.fetchone():
                    print("L1 to L2 load completion flag found")
                    return True
                else:
                    print(f"Flag not found yet, waiting {poke_interval} seconds...")
                    time.sleep(poke_interval)
        except Exception as e:
            print(f"Error checking flag: {e}")
            time.sleep(poke_interval)


@task
def wait_for_success_end() -> bool:
    """
    Wait for previous successful execution completion.
    This simulates waiting for external workflow completion.
    """
    poke_interval = 100  # seconds
    max_wait_time = 3600  # Maximum wait time in seconds
    
    start_time = time.time()
    
    while time.time() - start_time < max_wait_time:
        try:
            # In a real implementation, this would check external workflow status
            # For this example, we'll simulate by checking a timestamp file or API
            print(f"Checking for previous successful execution...")
            
            # Simulate finding successful execution after some time
            elapsed = time.time() - start_time
            if elapsed > 300:  # Simulate finding after 5 minutes
                print("Previous successful execution found")
                return True
            else:
                print(f"Previous execution not ready yet, waiting {poke_interval} seconds...")
                time.sleep(poke_interval)
        except Exception as e:
            print(f"Error checking previous execution: {e}")
            time.sleep(poke_interval)
    
    raise TimeoutError("Timeout waiting for previous successful execution")


@task(retries=0)
def run_sys_kill_all_session_pg() -> Dict[str, Any]:
    """
    Trigger session cleanup workflow.
    """
    print("Triggering sys_kill_all_session_pg workflow")
    # In a real implementation, this would trigger another Prefect flow
    # or external workflow system
    return {
        "workflow_id": "sys_kill_all_session_pg",
        "status": "triggered",
        "timestamp": datetime.now()
    }


@task(retries=0)
def run_wf_data_preparation_for_reports() -> Dict[str, Any]:
    """
    Trigger data preparation for reports workflow.
    """
    print("Triggering wf_data_preparation_for_reports workflow")
    # In a real implementation, this would trigger another Prefect flow
    # with specific pool configuration
    return {
        "workflow_id": "wf_data_preparation_for_reports",
        "pool": "dwh_l2",
        "pool_slots": 1,
        "status": "triggered",
        "timestamp": datetime.now()
    }


@task(retries=0)
def load_ds_client_segmentation() -> Dict[str, Any]:
    """
    Trigger client segmentation data load workflow.
    """
    print("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow")
    # In a real implementation, this would trigger another Prefect flow
    return {
        "workflow_id": "l1_to_l2_p_load_data_ds_client_segmentation_full",
        "status": "triggered",
        "timestamp": datetime.now()
    }


@task(retries=0)
def send_flg_to_sap() -> Dict[str, Any]:
    """
    Send completion flag to SAP system after client segmentation loading completes.
    """
    try:
        # First, check if the segmentation data exists
        with SqlAlchemyConnector.load("dwh-database") as connector:
            result = connector.execute(
                "SELECT COUNT(*) FROM wk_export.ds_client_segmentation_last_v"
            )
            count = result.fetchone()[0]
            print(f"Found {count} records in ds_client_segmentation_last_v")
        
        # Send flag to SAP system
        sap_endpoint = "https://sap-system.example.com/api/flags"
        payload = {
            "flag_type": "segmentation_complete",
            "timestamp": datetime.now().isoformat(),
            "record_count": count
        }
        
        # In a real implementation, use proper authentication
        response = requests.post(
            sap_endpoint,
            json=payload,
            timeout=30
        )
        response.raise_for_status()
        
        print("Successfully sent flag to SAP system")
        return {"status": "sent", "sap_response": response.json()}
        
    except Exception as e:
        print(f"Error sending flag to SAP: {e}")
        raise


@task
def email_on_failure(context: Dict[str, Any]) -> None:
    """
    Send notification email on workflow failure.
    """
    try:
        # In a real implementation, use email service or notification system
        recipients = "test@gmail.com"
        subject = "Airflow DAG Execution Failure"
        
        # Extract failure information from context
        flow_run_id = context.get("flow_run_id", "unknown")
        error_message = str(context.get("error", "Unknown error"))
        
        message = f"""
        Workflow Execution Failure Notification
        
        Flow Run ID: {flow_run_id}
        Error: {error_message}
        Time: {datetime.now()}
        
        Please check the workflow execution logs for details.
        """
        
        print(f"Would send email to {recipients}")
        print(f"Subject: {subject}")
        print(f"Message: {message}")
        
        # Actual email sending implementation would go here
        # e.g., using smtplib, SendGrid, etc.
        
    except Exception as e:
        print(f"Failed to send failure notification: {e}")


@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_workflow():
    """
    Main workflow for loading datasets from DWH L2 to L2 with 
    segmentation processing and SAP integration.
    """
    try:
        # Wait for L1 to L2 load completion
        wait_for_l2_full_load_result = wait_for_l2_full_load.submit()
        
        # Generate load ID after waiting
        load_id_result = get_load_id.submit(wait_for_result=wait_for_l2_full_load_result)
        load_id = load_id_result.result()
        
        # Register workflow
        registration_result = workflow_registration.submit(load_id, wait_for_result=load_id_result)
        
        # Wait for previous successful execution
        wait_for_success_end_result = wait_for_success_end.submit(wait_for_result=registration_result)
        
        # Run session cleanup
        cleanup_result = run_sys_kill_all_session_pg.submit(wait_for_result=wait_for_success_end_result)
        
        # Run parallel branches after cleanup
        data_prep_future = run_wf_data_preparation_for_reports.submit(wait_for_result=cleanup_result)
        segmentation_future = load_ds_client_segmentation.submit(wait_for_result=cleanup_result)
        
        # Wait for segmentation to complete and send flag to SAP
        segmentation_result = segmentation_future.result()
        sap_flag_result = send_flg_to_sap.submit(wait_for_result=segmentation_future)
        
        # Finalize workflow
        data_prep_result = data_prep_future.result()
        sap_flag_result.result()  # Ensure SAP flag is sent
        
        # End workflow
        end_result = end.submit(load_id, wait_for_result=[data_prep_future, sap_flag_result])
        end_result.result()
        
        print("Workflow completed successfully")
        
    except Exception as e:
        print(f"Workflow failed with error: {e}")
        # Send failure notification
        email_on_failure({"error": e, "flow_run_id": "main_workflow"})
        raise


if __name__ == "__main__":
    # Schedule type: manual
    # Start date: 2024-12-22
    # Catchup/backfill: False
    # Note: For scheduled execution, deploy this flow with appropriate schedule
    main_workflow()