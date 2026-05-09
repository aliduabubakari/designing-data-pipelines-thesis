import time
import datetime
import subprocess
from typing import Dict, Any

import requests
from dagster import (
    op,
    job,
    In,
    Out,
    configured,
    OpExecutionContext,
    Failure,
    DagsterInstance,
    build_resources,
    ConfigurableResource,
    EnvVar,
)


class DatabaseResource(ConfigurableResource):
    """Database connection resource for DWH"""
    connection_string: str = EnvVar("DWH_CONNECTION_STRING")

    def execute_query(self, query: str) -> list:
        """Execute SQL query and return results"""
        # Placeholder implementation - replace with actual DB driver
        import sqlite3
        conn = sqlite3.connect(":memory:")
        cursor = conn.cursor()
        cursor.execute(query)
        return cursor.fetchall()


class SAPResource(ConfigurableResource):
    """SAP HTTP API resource"""
    base_url: str = EnvVar("SAP_BASE_URL")
    auth_token: str = EnvVar("SAP_AUTH_TOKEN")

    def send_flag(self, data: Dict[str, Any]) -> bool:
        """Send flag to SAP system"""
        response = requests.post(
            f"{self.base_url}/flags",
            json=data,
            headers={"Authorization": f"Bearer {self.auth_token}"}
        )
        return response.status_code == 200


class EmailResource(ConfigurableResource):
    """Email notification resource"""
    smtp_server: str = EnvVar("SMTP_SERVER")
    smtp_port: int = 587
    username: str = EnvVar("EMAIL_USERNAME")
    password: str = EnvVar("EMAIL_PASSWORD")

    def send_notification(self, recipients: str, subject: str, body: str):
        """Send email notification"""
        import smtplib
        from email.mime.text import MIMEText
        from email.mime.multipart import MIMEMultipart

        msg = MIMEMultipart()
        msg['From'] = self.username
        msg['To'] = recipients
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))

        server = smtplib.SMTP(self.smtp_server, self.smtp_port)
        server.starttls()
        server.login(self.username, self.password)
        server.send_message(msg)
        server.quit()


@op
def wait_for_l2_full_load(context: OpExecutionContext, db: DatabaseResource) -> None:
    """Wait for L1 to L2 data load completion flag"""
    query = """
    select * from md.dwh_flag 
    where flag_cd = 'l1_to_l2_load_successfull' 
    and bussines_date = current_date - 1
    """
    poke_interval = 60
    
    while True:
        try:
            results = db.execute_query(query)
            if results:
                context.log.info("L2 full load flag found, proceeding...")
                break
            else:
                context.log.info("Waiting for L2 full load flag...")
                time.sleep(poke_interval)
        except Exception as e:
            context.log.error(f"Error checking L2 load flag: {e}")
            time.sleep(poke_interval)


@op(out=Out(str))
def get_load_id(context: OpExecutionContext) -> str:
    """Generate load identifier for the session"""
    load_id = f"load_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}"
    context.log.info(f"Generated load_id: {load_id}")
    return load_id


@op(ins={"load_id": In(str)})
def workflow_registration(context: OpExecutionContext, load_id: str) -> None:
    """Register workflow session in metadata system"""
    context.log.info(f"Registering workflow with load_id: {load_id}")
    # Placeholder for workflow registration logic
    time.sleep(1)


@op(ins={"load_id": In(str)})
def wait_for_success_end(context: OpExecutionContext, load_id: str) -> None:
    """Wait for previous successful execution completion"""
    poke_interval = 100
    execution_delta = datetime.timedelta(days=1)
    
    # Placeholder for checking external workflow completion
    # In real implementation, this would check workflow history
    context.log.info("Waiting for previous successful execution...")
    time.sleep(poke_interval)
    context.log.info("Previous execution completed successfully")


@op
def run_sys_kill_all_session_pg(context: OpExecutionContext) -> None:
    """Trigger session cleanup workflow"""
    context.log.info("Triggering sys_kill_all_session_pg workflow")
    # Placeholder for external workflow trigger
    # In real implementation, this would use Dagster's trigger or API call
    try:
        # Simulate external workflow execution
        time.sleep(5)
        context.log.info("sys_kill_all_session_pg completed successfully")
    except Exception as e:
        raise Failure(f"Failed to trigger sys_kill_all_session_pg: {e}")


@op
def run_wf_data_preparation_for_reports(context: OpExecutionContext) -> None:
    """Trigger data preparation for reports workflow"""
    context.log.info("Triggering wf_data_preparation_for_reports workflow")
    # Placeholder for external workflow trigger with pool configuration
    try:
        # Simulate external workflow execution
        time.sleep(10)
        context.log.info("wf_data_preparation_for_reports completed successfully")
    except Exception as e:
        raise Failure(f"Failed to trigger wf_data_preparation_for_reports: {e}")


@op
def load_ds_client_segmentation(context: OpExecutionContext) -> None:
    """Trigger client segmentation data load workflow"""
    context.log.info("Triggering l1_to_l2_p_load_data_ds_client_segmentation_full workflow")
    try:
        # Simulate external workflow execution
        time.sleep(15)
        context.log.info("Client segmentation load completed successfully")
    except Exception as e:
        raise Failure(f"Failed to trigger client segmentation load: {e}")


@op
def send_flg_to_sap(context: OpExecutionContext, sap: SAPResource) -> None:
    """Send completion flag to SAP system after client segmentation loading completes"""
    context.log.info("Sending completion flag to SAP")
    
    # Get data from client segmentation view (placeholder)
    segmentation_data = {
        "table": "wk_export.ds_client_segmentation_last_v",
        "status": "completed",
        "timestamp": datetime.datetime.now().isoformat()
    }
    
    try:
        success = sap.send_flag(segmentation_data)
        if success:
            context.log.info("Flag sent to SAP successfully")
        else:
            raise Failure("Failed to send flag to SAP")
    except Exception as e:
        raise Failure(f"Error sending flag to SAP: {e}")


@op(ins={"load_id": In(str)})
def end(context: OpExecutionContext, load_id: str) -> None:
    """Finalize workflow session with success status"""
    context.log.info(f"Finalizing workflow with load_id: {load_id}")
    # Placeholder for workflow finalization logic
    time.sleep(1)


@op
def email_on_failure(context: OpExecutionContext, email: EmailResource) -> None:
    """Send notification email on workflow failure"""
    context.log.info("Sending failure notification email")
    
    recipients = "test@gmail.com"
    subject = "Airflow DAG Execution Failure"
    body = f"""
    Workflow WF_MAIN_DATASETS_LOAD_L2_TO_L2 failed at {datetime.datetime.now()}
    
    Please check the logs for more details.
    """
    
    try:
        email.send_notification(recipients, subject, body)
        context.log.info("Failure notification sent successfully")
    except Exception as e:
        context.log.error(f"Failed to send email notification: {e}")


@job(
    resource_defs={
        "db": DatabaseResource,
        "sap": SAPResource,
        "email": EmailResource,
    }
)
def WF_MAIN_DATASETS_LOAD_L2_TO_L2():
    """Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration"""
    
    # Initial wait and setup
    wait_for_l2_full_load_result = wait_for_l2_full_load()
    load_id_result = get_load_id()
    workflow_registration_result = workflow_registration(load_id=load_id_result)
    wait_for_success_end_result = wait_for_success_end(load_id=load_id_result)
    
    # Session cleanup
    cleanup_result = run_sys_kill_all_session_pg()
    
    # Parallel branches after cleanup
    reports_preparation_result = run_wf_data_preparation_for_reports()
    segmentation_load_result = load_ds_client_segmentation()
    
    # SAP integration after segmentation
    sap_flag_result = send_flg_to_sap()
    
    # Finalization
    end_result = end(load_id=load_id_result)
    
    # Failure notification (always runs at the end)
    email_on_failure()


if __name__ == "__main__":
    # Execute the job locally for testing
    result = WF_MAIN_DATASETS_LOAD_L2_TO_L2.execute_in_process(
        run_config={
            "resources": {
                "db": {
                    "config": {
                        "connection_string": "sqlite:///:memory:"
                    }
                },
                "sap": {
                    "config": {
                        "base_url": "http://localhost:8000",
                        "auth_token": "test_token"
                    }
                },
                "email": {
                    "config": {
                        "smtp_server": "smtp.gmail.com",
                        "smtp_port": 587,
                        "username": "test@gmail.com",
                        "password": "test_password"
                    }
                }
            }
        }
    )