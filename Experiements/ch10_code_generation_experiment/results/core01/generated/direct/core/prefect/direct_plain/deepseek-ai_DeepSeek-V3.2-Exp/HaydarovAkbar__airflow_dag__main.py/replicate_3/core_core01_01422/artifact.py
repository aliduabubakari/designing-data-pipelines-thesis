import asyncio
import datetime
import time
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
    load_id = f"load_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}"
    print(f"Generated load ID: {load_id}")
    return load_id


@task(retries=0)
def workflow_registration(load_id: str) -> str:
    """
    Register workflow session in metadata system.
    """
    # In a real implementation, this would register the workflow in a metadata database
    print(f"Registering workflow session with load ID: {load_id}")
    # Simulate registration
    registration_id = f"reg_{load_id}"
    return registration_id


@task(retries=0)
def end(load_id: str) -> str:
    """
    Finalize workflow session with success status.
    """
    # In a real implementation, this would update the workflow status in metadata
    print(f"Finalizing workflow session with load ID: {load_id}")
    return f"success_{load_id}"


@task
def wait_for_l2_full_load() -> bool:
    """
    Wait for L1 to L2 data load completion flag.
    Uses polling mechanism to check database flag.
    """
    poke_interval = 60  # seconds
    max_attempts = 120  # Maximum 2 hours of waiting
    
    sql_query = """
    SELECT * FROM md.dwh_flag 
    WHERE flag_cd = 'l1_to_l2_load_successfull' 
    AND bussines_date = CURRENT_DATE - 1
    """
    
    for attempt in range(max_attempts):
        try:
            # Use SqlAlchemyConnector to execute query
            with SqlAlchemyConnector.load("dwh-database") as database:
                result = database.fetch_one(sql_query)
                
            if result:
                print("L1 to L2 load completion flag found.")
                return True
            else:
                print(f"Flag not found yet. Attempt {attempt + 1}/{max_attempts}. "
                      f"Waiting {poke_interval} seconds...")
                time.sleep(poke_interval)
        except Exception as e:
            print(f"Error checking flag: {e}. Waiting {poke_interval} seconds...")
            time.sleep(poke_interval)
    
    raise TimeoutError("Timeout waiting for L1 to L2 load completion flag")


@task
def wait_for_success_end() -> bool:
    """
    Wait for previous successful execution completion.
    Polls external workflow status.
    """
    poke_interval = 100  # seconds
    max_attempts = 864  # Maximum 24 hours of waiting (100 * 864 = 86400 seconds)
    
    # In a real implementation, this would query an external workflow system
    # For this example, we'll simulate waiting for a condition
    for attempt in range(max_attempts):
        try:
            # Simulate checking external workflow status
            # Replace with actual external workflow API call
            external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
            external_step_id = "end"
            
            # For demonstration, we'll assume success after 5 attempts
            if attempt >= 4:
                print(f"Previous execution of {external_workflow_id}/{external_step_id} completed.")
                return True
            else:
                print(f"Waiting for previous execution completion. "
                      f"Attempt {attempt + 1}/{max_attempts}. "
                      f"Waiting {poke_interval} seconds...")
                time.sleep(poke_interval)
        except Exception as e:
            print(f"Error checking external workflow: {e}. "
                  f"Waiting {poke_interval} seconds...")
            time.sleep(poke_interval)
    
    raise TimeoutError("Timeout waiting for previous execution completion")


@task(retries=0)
def run_sys_kill_all_session_pg() -> Dict[str, Any]:
    """
    Trigger session cleanup workflow.
    """
    target_workflow_id = "sys_kill_all_session_pg"
    wait_for_completion = True
    
    print(f"Triggering external workflow: {target_workflow_id}")
    
    # In a real implementation, this would trigger an external workflow
    # For demonstration, we'll simulate the trigger and wait
    if wait_for_completion:
        # Simulate waiting for completion
        time.sleep(2)
        print(f"External workflow {target_workflow_id} completed.")
    
    return {
        "workflow_id": target_workflow_id,
        "status": "completed",
        "timestamp": datetime.datetime.now().isoformat()
    }


@task(retries=0)
def run_wf_data_preparation_for_reports() -> Dict[str, Any]:
    """
    Trigger data preparation for reports workflow.
    """
    target_workflow_id = "wf_data_preparation_for_reports"
    wait_for_completion = True
    pool = "dwh_l2"
    pool_slots = 1
    
    print(f"Triggering external workflow: {target_workflow_id} "
          f"with pool={pool}, slots={pool_slots}")
    
    # In a real implementation, this would trigger an external workflow
    # For demonstration, we'll simulate the trigger and wait
    if wait_for_completion:
        # Simulate waiting for completion
        time.sleep(3)
        print(f"External workflow {target_workflow_id} completed.")
    
    return {
        "workflow_id": target_workflow_id,
        "status": "completed",
        "pool": pool,
        "pool_slots": pool_slots,
        "timestamp": datetime.datetime.now().isoformat()
    }


@task
def email_on_failure(context: Dict[str, Any]) -> bool:
    """
    Send notification email on workflow failure.
    """
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    
    # Extract failure information from context
    flow_run_id = context.get("flow_run_id", "unknown")
    flow_name = context.get("flow_name", "WF_MAIN_DATASETS_LOAD_L2_TO_L2")
    
    # In a real implementation, this would send an email
    # For demonstration, we'll log the notification
    print(f"Sending failure notification to {recipients}")
    print(f"Subject: {subject}")
    print(f"Flow: {flow_name} (ID: {flow_run_id}) failed.")
    
    return True


@task(retries=0)
def load_ds_client_segmentation() -> Dict[str, Any]:
    """
    Trigger client segmentation data load workflow.
    """
    target_workflow_id = "l1_to_l2_p_load_data_ds_client_segmentation_full"
    wait_for_completion = True
    
    print(f"Triggering external workflow: {target_workflow_id}")
    
    # In a real implementation, this would trigger an external workflow
    # For demonstration, we'll simulate the trigger and wait
    if wait_for_completion:
        # Simulate waiting for completion
        time.sleep(4)
        print(f"External workflow {target_workflow_id} completed.")
    
    return {
        "workflow_id": target_workflow_id,
        "status": "completed",
        "timestamp": datetime.datetime.now().isoformat()
    }


@task(retries=0)
def send_flg_to_sap(segmentation_data: Optional[Dict[str, Any]] = None) -> bool:
    """
    Send completion flag to SAP system after client segmentation loading completes.
    """
    # In a real implementation, this would:
    # 1. Query wk_export.ds_client_segmentation_last_v
    # 2. Send data to SAP via HTTP API
    
    print("Querying client segmentation data...")
    
    # Query the segmentation view
    sql_query = "SELECT * FROM wk_export.ds_client_segmentation_last_v LIMIT 1"
    
    try:
        with SqlAlchemyConnector.load("dwh-database") as database:
            result = database.fetch_one(sql_query)
        
        if result:
            print(f"Retrieved segmentation data: {result}")
            
            # Prepare data for SAP
            sap_payload = {
                "segmentation_data": dict(result),
                "timestamp": datetime.datetime.now().isoformat(),
                "flag": "client_segmentation_complete"
            }
            
            # Send to SAP (simulated)
            # In real implementation, use requests.post() to SAP API
            sap_endpoint = "https://sap-system.example.com/api/flags"
            print(f"Sending flag to SAP endpoint: {sap_endpoint}")
            print(f"Payload: {sap_payload}")
            
            # Simulate HTTP request
            # response = requests.post(sap_endpoint, json=sap_payload, timeout=30)
            # response.raise_for_status()
            
            print("Flag successfully sent to SAP.")
            return True
        else:
            print("No segmentation data found.")
            return False
            
    except Exception as e:
        print(f"Error sending flag to SAP: {e}")
        raise


@flow(name="WF_MAIN_DATASETS_LOAD_L2_TO_L2")
def main_workflow():
    """
    Main workflow for loading datasets from DWH L2 to L2 with segmentation 
    processing and SAP integration.
    """
    # Schedule type: manual
    # Start date: 2024-12-22
    # Catchup/backfill: False
    
    try:
        # Step 1: Wait for L2 full load completion
        l2_load_complete = wait_for_l2_full_load()
        
        # Step 2: Generate load ID
        load_id = get_load_id()
        
        # Step 3: Register workflow
        registration_id = workflow_registration(load_id)
        
        # Step 4: Wait for previous successful execution
        previous_success = wait_for_success_end()
        
        # Step 5: Run session cleanup
        cleanup_result = run_sys_kill_all_session_pg()
        
        # Step 6: Parallel execution branches
        # Branch A: Data preparation for reports
        # Branch B: Client segmentation loading
        
        # Submit tasks for parallel execution
        data_prep_future = run_wf_data_preparation_for_reports.submit()
        segmentation_future = load_ds_client_segmentation.submit()
        
        # Wait for both branches to complete
        data_prep_result = data_prep_future.result()
        segmentation_result = segmentation_future.result()
        
        # Step 7: Send flag to SAP after segmentation completes
        sap_success = send_flg_to_sap(segmentation_result)
        
        # Step 8: Finalize workflow
        final_result = end(load_id)
        
        print("Workflow completed successfully.")
        return {
            "load_id": load_id,
            "registration_id": registration_id,
            "cleanup_result": cleanup_result,
            "data_prep_result": data_prep_result,
            "segmentation_result": segmentation_result,
            "sap_success": sap_success,
            "final_result": final_result
        }
        
    except Exception as e:
        # Step 9: Send failure notification
        context = {
            "flow_run_id": "current_run_id",  # In real flow, this would be actual flow run ID
            "flow_name": "WF_MAIN_DATASETS_LOAD_L2_TO_L2",
            "error": str(e)
        }
        email_on_failure(context)
        raise


if __name__ == "__main__":
    # Local execution
    main_workflow()