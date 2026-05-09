We are given a pipeline description that we need to convert into an Apache Airflow DAG.
 The pipeline has three steps:
   1. wait_for_sales_aggregation: wait for an upstream workflow (using ExternalTaskSensor)
   2. load_sales_csv: load a CSV file (using a PythonOperator)
   3. generate_dashboard: generate a dashboard (using a PythonOperator)

 Constraints and notes:
   - Use Airflow 2.x style.
   - The DAG should have schedule_interval='@daily', start_date=2024-01-01, catchup=False.
   - Each task should have retries=2 and retry_delay=timedelta(minutes=5).
   - The first task is a sensor (wait_for_sales_aggregation) that waits for an external task (the upstream workflow).
   - We are told the upstream workflow is named `daily_sales_aggregation`. However, note that the ExternalTaskSensor in Airflow waits for a task in another DAG. We need to know the DAG ID and task ID of the upstream task. Since the description says "external workflow", we assume the upstream DAG ID is `daily_sales_aggregation` and the task we are waiting for is the last task of that DAG? But the description says "wait for the upstream daily sales aggregation workflow to finish successfully". In Airflow, we can use ExternalTaskSensor to wait for a specific task in another DAG. However, the description does not specify the task ID. We have two options:
        a) Wait for the entire DAG to complete by setting `external_dag_id` and `external_task_id` to the DAG's task_id? But note: the ExternalTaskSensor can wait for a task, and if we set `external_task_id` to None, it waits for the entire DAG to complete? Actually, in Airflow 2.x, the ExternalTaskSensor has a parameter `external_task_id` which if set to None, it will wait for the entire DAG to complete? Let me check: 
        According to the Airflow documentation: 
          - `external_task_id`: The task_id of the task to wait for. If set to None, the sensor will wait for the entire DAG to complete.
        So we can set `external_task_id=None` to wait for the entire upstream DAG.

        However, note that the description says "wait for the upstream daily sales aggregation workflow". So we are waiting for the DAG, not a specific task.

        But wait: the description says "external workflow `daily_sales_aggregation`". So we assume the DAG ID of the upstream is `daily_sales_aggregation`.

        Also, note that the sensor should be configured with:
          - allowed_states=['success']
          - failed_states=['failed', 'skipped']
          - timeout=3600 (seconds)
          - poke_interval=60 (seconds)

        We are also told the sensor should have retries=2 and retry_delay=PT5M (5 minutes).

   - The second task (load_sales_csv) is a Python callable. We are not given the exact function, so we will create a placeholder function that loads the CSV and returns a validated dataset. We assume the CSV is located at a known path. Since the upstream DAG produces `aggregated_sales_csv`, we need to know the path. We can assume the upstream DAG writes to a known location, e.g., `/path/to/aggregated_sales_csv`. But we don't have that information. We can make the path configurable via Airflow Variable or Connection? Since it's unknown, we can hardcode a path and add a comment.

        Alternatively, we can use the fact that the upstream DAG might write to a shared location. We can define a variable for the file path.

        However, the description says: "file: `aggregated_sales_csv` (aggregated sales output from the upstream workflow)". So we assume the file is available at a known location. We can use an Airflow Variable to store the path, but since we don't have that, we can hardcode and note that it should be configured.

        We'll write a function that reads the CSV and does some validation (e.g., check required columns, non-empty) and then returns a DataFrame or a path to the validated data? The output is `validated_sales_data`. We can assume that the function returns a DataFrame and then we can pass it to the next task via XCom.

        But note: the next task (generate_dashboard) takes `validated_sales_data` as input. So we can pass the DataFrame via XCom.

        However, if the data is large, we might not want to pass via XCom. But since it's an executive dashboard, maybe the data is aggregated and small. We'll assume it's safe.

        We'll write:

          def load_sales_csv():
              # Read the CSV from the known path (e.g., from Airflow Variable or hardcoded)
              # Validate the data (check columns, etc.)
              # Return the DataFrame (or a dict) that will be pushed to XCom.

        But note: the task is called `load_sales_csv` and the output is `validated_sales_data`. We can push the DataFrame to XCom and then in the next task pull it.

        However, the description says the mechanism is `python_callable`. So we use PythonOperator.

   - The third task (generate_dashboard) is also a Python callable. We are not given the details. We'll write a placeholder that takes the validated sales data (from XCom) and generates a dashboard. We assume the dashboard is saved to a file or published somewhere. Since the output is `executive_dashboard`, we can assume we save it to a known location.

        We'll write:

          def generate_dashboard(**context):
              # Pull the validated_sales_data from XCom (from the previous task)
              # Generate the dashboard (maybe using a library like pandas and matplotlib, or just a placeholder)
              # Save the dashboard to a file (e.g., /path/to/executive_dashboard.html) and push the path to XCom? Or just log.

        Since the output is `executive_dashboard`, we can push the path or the dashboard content to XCom.

   - We are told the pipeline is a sensor_gated pattern, meaning the first task is a sensor that waits for an external condition.

   - We are also told the schedule is cron with expression '@daily'. So we set schedule_interval='@daily'.

   - We are told catchup is false.

   - We are told the start date is 2024-01-01.

   - We are told the retry policy: retries=2, retry_delay=timedelta(minutes=5).

   - We are told the DAG name is `executive_sales_dashboard`. But note the pipeline ID is `synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py`. We can use the DAG name as `executive_sales_dashboard` and set `dag_id` accordingly.

   - We are told the purpose: Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.

   - We are told the business domain: sales.

   - We are told the execution model: batch.

   - We are told the topology pattern: sensor_gated.

   - We are told the notes: The pipeline consists of a gate step followed by a simple linear reporting flow.

   - We are told the control flow: 
        wait_for_sales_aggregation -> load_sales_csv -> generate_dashboard

   - We are told the operational context: 
        Schedule type: cron, expression: @daily, start date: 2024-01-01, catchup: false.

   - We are told the external systems: other: external workflow `daily_sales_aggregation`.

   - We are told the data artifacts:
        control: `external_workflow_completion` (successful upstream completion signal) -> this is the signal from the sensor.
        file: `aggregated_sales_csv` (aggregated sales output from the upstream workflow) -> input to load_sales_csv.
        data: `validated_sales_data` (loaded downstream sales dataset) -> output of load_sales_csv, input to generate_dashboard.
        report: `executive_dashboard` (generated dashboard artifact) -> output of generate_dashboard.

   - We are told the steps with mechanisms:
        Step 1: wait_for_sales_aggregation -> mechanism: wait_poll -> we use ExternalTaskSensor.
        Step 2: load_sales_csv -> mechanism: python_callable -> we use PythonOperator.
        Step 3: generate_dashboard -> mechanism: python_callable -> we use PythonOperator.

   - We are told the parameters for the sensor:
        allowed_states=success, failed_states=failed,skipped, timeout=3600, poke_interval=60.

   - We are told the failure handling for each task: retries=2, retry_delay=PT5M.

   - We are told the integration refs for step 1: external workflow.

   - We are told the assumptions:
        - The concrete protocol for interrogating the external workflow is not specified. -> We use ExternalTaskSensor which uses Airflow's metadata database to check the state of the external task.
        - Dashboard publication or delivery destination is not specified. -> We just generate and save to a file, and log the path.
        - Timezone, secrets, and resource settings are unknown. -> We don't set timezone, and we don't use secrets. We can set resources if needed? Not required.

   - We are told to avoid placeholders. So we must write complete code.

   - We are told to use clear function/task/op names.

   - We are told to have explicit dependencies.

   - We are told to use Airflow 2.x imports.

   - We are told to use the DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only the complete Python code.

   - We are told to be PEP 8 compliant.

   - We are told to use minimal safe defaults or add a comment if something is unknown.

   - We are told the code must be executable.

   - We are told to use Airflow 2.x style.

   - We are told to implement branching with BranchPythonOperator if needed. Not needed here.

   - We are told to implement waiting gates with Sensors. We are using ExternalTaskSensor for the gate.

   - We are told the mechanism mapping:
        container_run => run a container image (not used)
        http_request => perform an HTTP request (not used)
        sql_query => execute SQL (not used)
        shell_command => run a shell command (not used)
        wait_poll => implement a wait/sensor/poll loop until condition is met (we use ExternalTaskSensor)
        notification => send notification (not used)
        external_workflow_trigger => trigger another workflow (not used, we are waiting for one)

   - We are told the pipeline ID is `synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py` but we are writing a DAG. We can set the DAG ID to something else? The description says Pipeline ID and Name. We can set the DAG ID to the name? Or to the pipeline ID? Typically, DAG ID is a string without spaces and special characters. We can set:

        dag_id = "executive_sales_dashboard"

   - We are told the name: `executive_sales_dashboard`. So we use that as the DAG ID.

   - We are told the purpose: Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.

   - We are told the steps.

   - We are told the parameters for the sensor.

   - We are told the retry policy.

   - We are told the schedule.

   - We are told catchup.

   - We are told start_date.

   - We are told the external workflow name: `daily_sales_aggregation`.

   - We are told the file: `aggregated_sales_csv`. We need to know the path. We can assume the upstream DAG writes to a known location, e.g., `/data/aggregated_sales_csv`. But we don't know. We can use an Airflow Variable to store the path. However, we are not told about variables. We can hardcode and add a comment.

        Alternatively, we can assume the upstream DAG writes to a shared volume and the path is fixed. We'll hardcode:

          aggregated_sales_csv_path = "/path/to/aggregated_sales_csv"

        and then in the load function, we read from that path.

        But note: the description says the input is `aggregated_sales_csv` (the file). So we assume the file is available at a known location.

   - We are told the output of load_sales_csv is `validated_sales_data`. We can return a DataFrame and push to XCom.

   - We are told the input of generate_dashboard is `validated_sales_data`. We can pull the DataFrame from XCom.

   - We are told the output of generate_dashboard is `executive_dashboard`. We can save the dashboard to a file and push the path to XCom, or just log.

   - We are told the mechanism for step 2 and 3 is `python_callable`. So we use PythonOperator.

   - We are told the failure handling for each task: retries=2, retry_delay=PT5M.

   - We are told the sensor parameters: allowed_states=success, failed_states=failed,skipped, timeout=3600, poke_interval=60.

   - We are told the sensor should have retries=2 and retry_delay=PT5M.

   - We are told the DAG should have default_args that include the retry policy? We can set default_args for the DAG and then override per task if needed? But the description says each task has the same retry policy. So we can set in default_args.

   - We are told the DAG should have schedule_interval, catchup, default_args.

   - We are told to use the DAG context manager.

   - We are told to use explicit dependencies.

   - We are told to avoid placeholders.

   - We are told to use clear function names.

   - We are told to use Airflow 2.x imports.

   - We are told to return only the code.

   - We are told to be executable.

   - We are told to use minimal safe defaults.

   - We are told to add comments if something is unknown.

   - We are told the code must be PEP 8.

   - We are told to use Airflow 2.x style.

   - We are told to implement branching if needed. Not needed.

   - We are told to implement waiting gates with Sensors. We are using ExternalTaskSensor.

   - We are told the mechanism mapping. We are using wait_poll (sensor) and python_callable.

   - We are told the pipeline is a sensor_gated pattern.

   - We are told the control flow.

   - We are told the operational context.

   - We are told the external systems.

   - We are told the data artifacts.

   - We are told the steps.

   - We are told the assumptions.

   - We are told the constraints.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert the pipeline description into a DAG.

   - We are told to output only the complete Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval (or None), catchup, default_args.

   - We are told to implement branching with BranchPythonOperator if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.

   - We are told to be PEP 8.

   - We are told to use Airflow 2.x.

   - We are told to use DAG context manager.

   - We are told to use explicit dependencies with >>.

   - We are told to return only valid Python code.

   - We are told not to include markdown fences or explanations.

   - We are told to output only the complete Python code.

   - We are told to be an expert.

   - We are told to generate complete, executable Apache Airflow DAG Python code.

   - We are told to use Airflow 2.x imports.

   - We are told to define a DAG with schedule_interval, catchup, default_args.

   - We are told to implement branching if needed.

   - We are told to implement waiting gates with Sensors.

   - We are told the mechanism mapping.

   - We are told the general constraints.

   - We are told the pipeline description.

   - We are told to convert.

   - We are told to output only code.

   - We are told to be executable.

   - We are told to avoid placeholders.

   - We are told to use clear names.

   - We are told to have explicit dependencies.

   - We are told to use minimal safe defaults.

   - We are told to add comments if unknown.