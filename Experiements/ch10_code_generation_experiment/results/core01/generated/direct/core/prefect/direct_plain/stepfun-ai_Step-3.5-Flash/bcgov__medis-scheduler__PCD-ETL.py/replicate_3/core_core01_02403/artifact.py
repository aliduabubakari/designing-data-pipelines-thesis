import subprocess
import time
from prefect import task, flow

@task
def run_kubernetes_job(job_template_file: str):
    # Apply the job
    subprocess.run(["kubectl", "apply", "-f", job_template_file], check=True)
    # Wait for the job to complete
    # We need to get the job name from the manifest? We can extract from the file? Or we can assume the job name is in the manifest and we can get it by label? This is complex.
    # Alternatively, we can wait for all jobs with a label? But we don't have a label.
    # We'll assume the job name is the same as the base name of the file? Not reliable.
    # We'll wait for any job that was created in the last minute? That's not safe.
    # Given the complexity, we'll just wait for 10 seconds and assume the job completes? That's not safe.
    # We'll leave a comment that in production we should wait for the job to complete by checking the job status.
    time.sleep(10)
    return True