# Containerized Semantic Enrichment Pipeline

Pipeline Summary:
- Pipeline ID: synthetic_docker_pipeline_01_intertwino
- Name: pipeline_execution_dag
- Purpose: Execute a linear containerized enrichment workflow that loads CSV files, reconciles values, enriches with OpenMeteo weather properties, extends columns, and saves a final CSV output.
- Execution model: batch
- Topology pattern: linear
- Business domain: semantic_enrichment
- Notes: This is a SemT-style enrichment pipeline. Its meaning depends on preserving operation types such as load-and-modify, reconciliation, weather enrichment, and column extension instead of flattening them into generic transformation labels.

Control Flow:
- Entry points:
  - load_and_modify
- Dependencies:
  - load_and_modify -> reconciliation
  - reconciliation -> openmeteo_extension
  - openmeteo_extension -> column_extension
  - column_extension -> save

Operational Context:
- Schedule type: manual
- Schedule expression: unknown
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=1`

External Systems:
- http_api: Load and Modify API (http://load-and-modify:3003/api/)
- http_api: Reconciliation API (http://reconciliation:3000/api/reconciliation)
- http_api: OpenMeteo Extension API (http://openmeteo:3000/api/extension)
- http_api: Column Extension API (http://column-extension:3000/api/extension)
- filesystem: shared data directory (`/app/data`)
- container_runtime: Docker (`unix://var/run/docker.sock`)

Data Artifacts / Interfaces:
- file_pattern: `*.csv` (input CSV files)
- file_pattern: `table_data_*.json` (load-and-modify outputs)
- file_pattern: `reconciliated_data_*.json` (reconciliation outputs)
- file_pattern: `openmeteo_extended_data_*.json` (weather-enriched outputs)
- file_pattern: `column_extended_data_*.json` (column-extension outputs)
- file: `final_output.csv` (final exported CSV)

Pipeline Steps:
1. load_and_modify — load_and_modify
  - Objective: Load CSV files and reshape them into the intermediate table-data representation.
  - Mechanism: container_run
  - Inputs: `*.csv`
  - Outputs: `table_data_*.json`
  - Parameters: `api_url=http://load-and-modify:3003/api/`, `input_pattern=*.csv`, `output_pattern=table_data_{}.json`, `dataset_id=2`, `date_column=Fecha_id`, `table_name=JOT_{}`
  - Integration refs: Load and Modify API, shared data directory, container runtime
  - Failure handling: retries=1
2. reconciliation — reconciliation
  - Objective: Reconcile values through the reconciliation service.
  - Mechanism: container_run
  - Inputs: `table_data_*.json`
  - Outputs: `reconciliated_data_*.json`
  - Parameters: `api_url=http://reconciliation:3000/api/reconciliation`, `reconciliator_id=1`, `column_name=column_to_reconcile`, `input_pattern=table_data_*.json`, `output_pattern=reconciliated_data_{}.json`
  - Integration refs: Reconciliation API, shared data directory, container runtime
  - Failure handling: retries=1
3. openmeteo_extension — openmeteo_extension
  - Objective: Enrich reconciled data with weather properties.
  - Mechanism: container_run
  - Inputs: `reconciliated_data_*.json`
  - Outputs: `openmeteo_extended_data_*.json`
  - Parameters: `api_url=http://openmeteo:3000/api/extension`, `extender_id=1`, `properties=temperature,humidity`, `input_pattern=reconciliated_data_*.json`, `output_pattern=openmeteo_extended_data_{}.json`
  - Integration refs: OpenMeteo Extension API, shared data directory, container runtime
  - Failure handling: retries=1
4. column_extension — column_extension
  - Objective: Extend the weather-enriched records with additional columns.
  - Mechanism: container_run
  - Inputs: `openmeteo_extended_data_*.json`
  - Outputs: `column_extended_data_*.json`
  - Parameters: `api_url=http://column-extension:3000/api/extension`, `id_extender=1`, `properties=property1,property2`, `input_pattern=openmeteo_extended_data_*.json`, `output_pattern=column_extended_data_{}.json`
  - Integration refs: Column Extension API, shared data directory, container runtime
  - Failure handling: retries=1
5. save — save
  - Objective: Persist the processed result as a final CSV output.
  - Mechanism: container_run
  - Inputs: `column_extended_data_*.json`
  - Outputs: `final_output.csv`
  - Parameters: `input_pattern=column_extended_data_*.json`, `output_filename=final_output.csv`, `data_directory=/app/data`
  - Integration refs: shared data directory, container runtime
  - Failure handling: retries=1

Assumptions / Unknowns:
- Exact container image names are unknown.
- Exact request payload schemas for the APIs are unknown.
- Timezone is unknown.
- Secret references, runtime resources, and container network identifiers are unknown from the available evidence.
