# Healthcare Claims Processing ETL Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_staged_etl_00_healthcare_claims_processing.py
- Name: healthcare_claims_processing_etl
- Purpose: Extract claims and provider data, join and transform them, then load analytics tables and refresh downstream BI reporting.
- Execution model: batch
- Topology pattern: staged_etl
- Business domain: healthcare
- Notes: This case combines multi-source extraction, shared transformation, and dual downstream consumers.

Control Flow:
- Entry points:
  - extract_claims
  - extract_providers
- Dependencies:
  - extract_claims -> transform_join
  - extract_providers -> transform_join
  - transform_join -> load_warehouse
  - transform_join -> refresh_bi

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- filesystem: CSV files
- database: analytics warehouse
- cloud_service: BI tools

Data Artifacts / Interfaces:
- file: `claims.csv` (patient claims input)
- file: `providers.csv` (provider input)
- data: `claims_data_extracted` (claims extraction output)
- data: `providers_data_extracted` (provider extraction output)
- data: `transformed_data` (joined and transformed claims/provider dataset)
- table: `healthcare_analytics.claims_fact` (warehouse fact table)
- table: `healthcare_analytics.providers_dim` (warehouse dimension table)
- notification: `bi_refresh_initiated` (BI refresh trigger signal)

Pipeline Steps:
1. extract_claims — extract_claims
  - Objective: Extract patient claims from the claims CSV.
  - Mechanism: python_callable
  - Inputs: `claims.csv`
  - Outputs: `claims_data_extracted`
  - Parameters: none observed
  - Integration refs: CSV files
  - Failure handling: retries=2, retry_delay=PT5M
2. extract_providers — extract_providers
  - Objective: Extract provider data from the providers CSV.
  - Mechanism: python_callable
  - Inputs: `providers.csv`
  - Outputs: `providers_data_extracted`
  - Parameters: none observed
  - Integration refs: CSV files
  - Failure handling: retries=2, retry_delay=PT5M
3. transform_join — transform_join
  - Objective: Join claims and providers, anonymize PII, and compute risk scores.
  - Mechanism: python_callable
  - Inputs: `claims_data_extracted`, `providers_data_extracted`
  - Outputs: `transformed_data`
  - Parameters: anonymization and scoring details not further specified
  - Integration refs: none observed
  - Failure handling: retries=2, retry_delay=PT5M
4. load_warehouse — load_warehouse
  - Objective: Load transformed results into analytics warehouse tables.
  - Mechanism: python_callable
  - Inputs: `transformed_data`
  - Outputs: `healthcare_analytics.claims_fact`, `healthcare_analytics.providers_dim`
  - Parameters: none observed
  - Integration refs: analytics warehouse
  - Failure handling: retries=2, retry_delay=PT5M
5. refresh_bi — refresh_bi
  - Objective: Trigger BI refresh after the transformation stage completes.
  - Mechanism: python_callable
  - Inputs: `transformed_data`
  - Outputs: `bi_refresh_initiated`
  - Parameters: none observed
  - Integration refs: BI tools
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- Start date observed in the structured evidence is `2024-01-01`.
- The specific warehouse and BI products are unknown.
- Timezone, secret references, environment variables, and resource settings are unknown.
