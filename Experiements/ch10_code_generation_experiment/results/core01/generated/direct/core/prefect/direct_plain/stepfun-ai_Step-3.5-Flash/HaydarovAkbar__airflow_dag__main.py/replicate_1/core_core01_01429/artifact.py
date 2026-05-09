from prefect import flow, task
import time
from datetime import datetime, timedelta
import requests

# Simulated database connection for wait_poll operations
class DWHConnection:
    def execute_query(self, query):
        # Simulate database query execution
        time.sleep(0.1)
        # For simulation: return True if query would return results
        return True

dwh_conn = DWHConnection()

@task
def wait_for_l2_full_load():
    """
    Wait for L1 to L2 data load completion flag using wait_poll mechanism.
    Step parameters: 
      sql_query=select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1
      poke_interval=60
    """
    sql_query = "select * from md.dwh_flag where flag_cd = 'l1_to_l2_load_successfull' and bussines_date = current_date - 1"
    poke_interval = 60
    
    while True:
        # Execute query to check condition
        condition_met = dwh_conn.execute_query(sql_query)
        if condition_met:
            return True
        time.sleep(poke_interval)

@task
def get_load_id():
    """Generate load identifier for the session (python_callable mechanism)."""
    load_id = f"LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    return load_id

@task
def workflow_registration(load_id):
    """Register workflow session in metadata system (python_callable mechanism)."""
    # Simulate registration
    print(f"Registering workflow with load_id: {load_id}")
    return True

@task
def wait_for_success_end():
    """
    Wait for previous successful execution completion using wait_poll mechanism.
    Step parameters:
      external_workflow_id=WF_MAIN_DATASETS_LOAD_L2_TO_L2
      external_step_id=end
      poke_interval=100
      execution_delta=1 day
    """
    external_workflow_id = "WF_MAIN_DATASETS_LOAD_L2_TO_L2"
    external_step_id = "end"
    poke_interval = 100
    execution_delta = timedelta(days=1)
    
    # Calculate cutoff time (1 day ago)
    cutoff_time = datetime.now() - execution_delta
    
    while True:
        # Simulate checking metadata system for successful execution
        # In reality: query metadata DB for successful runs of external_workflow_id with external_step_id after cutoff_time
        condition_met = True  # Simulated condition
        if condition_met:
            return True
        time.sleep(poke_interval)

@task
def trigger_external_workflow(target_workflow_id, wait_for_completion=False, pool=None, pool_slots=None):
    """
    Generic task to trigger external workflows (external_workflow_trigger mechanism).
    Simulates triggering another workflow/job and optionally waiting for completion.
    """
    print(f"Triggering external workflow: {target_workflow_id}")
    if pool:
        print(f"  Using pool: {pool}, slots: {pool_slots}")
    
    if wait_for_completion:
        # Simulate waiting for external workflow completion
        # In reality: poll external workflow status until completion
        time.sleep(2)  # Simulate processing time
        print(f"External workflow {target_workflow_id} completed")
    return True

@task