from dagster import op, job, DagsterInstance
from dagster.core.definitions.sensor import RunRequest
import time
import requests
import subprocess
import psycopg2
from datetime import datetime, timedelta

# Minimal resource/config stubs
DB_CONNECTION = {
    'host': 'localhost',
    'database': 'dwh',
    'user': 'user',
    'password': 'password'
}

SAP_API_URL = 'https://sap-api.example.com/flag'

@op
def wait_for_l2_full_load():
    conn = psycopg2.connect(**DB_CONNECTION)
    cursor = conn.cursor()
    while True:
        cursor.execute("""
            SELECT * FROM md.dwh_flag 
            WHERE flag_cd = 'l1_to_l2_load_successfull' 
            AND bussines_date = CURRENT_DATE - INTERVAL '1 day'
        """)
        result = cursor.fetchone()
        if result:
            break
        time.sleep(60)
    cursor.close()
    conn.close()

@op
def get_load_id():
    return f"load_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

@op
def workflow_registration(load_id):
    # Minimal implementation for workflow registration
    print(f"Registering workflow with load_id: {load_id}")
    return load_id

@op
def wait_for_success_end():
    # Simplified wait implementation - in real scenario would check external workflow status
    time.sleep(5)  # Simulating wait
    return True

@op
def run_sys_kill_all_session_pg():
    # Minimal implementation for external workflow trigger
    print("Triggering sys_kill_all_session_pg workflow")
    # In real scenario: trigger external workflow and wait for completion
    return True

@op
def run_wf_data_preparation_for_reports():
    # Minimal implementation for external workflow trigger
    print("Triggering wf_data_preparation_for_reports workflow")
    # In real scenario: trigger external workflow and wait for completion
    return True

@op
def load_ds_client_segmentation():
    # Minimal implementation for external workflow trigger
    print("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow")
    # In real scenario: trigger external workflow and wait for completion
    return True

@op
def send_flg_to_sap():
    # Minimal implementation for SAP flag sending
    try:
        response = requests.post(SAP_API_URL, json={'status': 'completed'})
        response.raise_for_status()
        print("Flag sent to SAP successfully")
    except Exception as e:
        print(f"Failed to send flag to SAP: {e}")
        raise

@op
def end(load_id):
    print(f"Finalizing workflow session {load_id} with success status")
    return load_id

@op
def email_on_failure():
    # Minimal implementation for failure notification
    print("Sending failure email to test@gmail.com")
    # In real scenario: implement actual email sending logic

@job
def wf_main_datasets_load_l2_to_l2():
    load_id = get_load_id(wait_for_l2_full_load())
    registered_id = workflow_registration(load_id)
    wait_success = wait_for_success_end()
    cleanup_done = run_sys_kill_all_session_pg()
    
    # Parallel execution branches
    data_prep = run_wf_data_preparation_for_reports()
    segmentation_load = load_ds_client_segmentation()
    
    # Dependencies after parallel execution
    sap_flag = send_flg_to_sap(segmentation_load)
    final_step = end(registered_id)
    
    # Failure notification (would be triggered on failure in real scenario)
    email_on_failure()

if __name__ == '__main__':
    wf_main_datasets_load_l2_to_l2.execute_in_process()