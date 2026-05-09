# Procurement Supplier Validation Pipeline

Pipeline Summary:
- Pipeline ID: procurement_supplier_validation_pipeline
- Name: procurement_supplier_validation_v1
- Purpose: Standardize supplier CSV data, reconcile supplier names against Wikidata entities, and export an enriched validated supplier dataset.
- Execution model: batch
- Topology pattern: linear
- Business domain: procurement
- Notes: This case uses containerized reconciliation stages and a manual execution context.

Control Flow:
- Entry points:
  - load_and_modify_suppliers
- Dependencies:
  - load_and_modify_suppliers -> reconcile_supplier_entities
  - reconcile_supplier_entities -> save_validated_suppliers

Operational Context:
- Schedule type: manual
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=1`

External Systems:
- other: Wikidata entity reconciliation service (`wikidataEntity`)
- filesystem: host filesystem

Data Artifacts / Interfaces:
- file: `suppliers.csv`
- file: `table_data_2.json`
- file: `reconciled_table_2.json`
- file: `enriched_data_2.csv`

Pipeline Steps:
1. load_and_modify_suppliers — load_and_modify_suppliers
  - Objective: Ingest and standardize supplier CSV data into structured JSON.
  - Mechanism: container_run
  - Inputs: `suppliers.csv`
  - Outputs: `table_data_2.json`
  - Parameters: `input_pattern=suppliers.csv`, `output_pattern=table_data_2.json`, `dataset_id=2`, `table_name=JOT_`
  - Integration refs: filesystem
  - Failure handling: retries=1
2. reconcile_supplier_entities — reconcile_supplier_entities
  - Objective: Reconcile supplier names against Wikidata entities.
  - Mechanism: container_run
  - Inputs: `table_data_2.json`
  - Outputs: `reconciled_table_2.json`
  - Parameters: `column_name=supplier_name`, `reconciliator_id=wikidataEntity`, `dataset_id=2`
  - Integration refs: Wikidata reconciliation service
  - Failure handling: retries=1
3. save_validated_suppliers — save_validated_suppliers
  - Objective: Export the enriched supplier data as CSV.
  - Mechanism: container_run
  - Inputs: `reconciled_table_2.json`
  - Outputs: `enriched_data_2.csv`
  - Parameters: `output_filename=enriched_data_2.csv`, `dataset_id=2`
  - Integration refs: filesystem
  - Failure handling: retries=1

Assumptions / Unknowns:
- The evidence calls Wikidata a database, but this intent treats it as a reconciliation-oriented external service.
- Schedule timing and secret handling are not specified beyond manual execution.
