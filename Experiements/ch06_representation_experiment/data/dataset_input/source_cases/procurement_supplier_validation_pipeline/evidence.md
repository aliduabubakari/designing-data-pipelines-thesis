# Procurement Supplier Validation Pipeline Evidence Bundle

## Thesis Name

Procurement Supplier Validation Pipeline

## Pipeline Identifier

- corpus pipeline id: `procurement_supplier_validation_pipeline`
- pipeline name: `procurement_supplier_validation_v1`

## Why This Case Was Selected

- representative reconciliation-oriented case using Wikidata entity matching;
- useful for testing whether containerized supplier standardization and reconciliation semantics are preserved;
- adds a procurement domain pipeline with explicit external knowledge-base linkage.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/procurement_supplier_validation_pipeline/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/procurement_supplier_validation_pipeline/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/procurement_supplier_validation_pipeline.pipelinespec.json`

## Evidence Summary

- The pipeline standardizes supplier CSV data into JSON, reconciles supplier names against Wikidata entities, and exports an enriched CSV.
- All visible stages are containerized and use file handoffs.
- The workflow is manual and non-catchup in the structured evidence.

## Known Ambiguities To Preserve

- The structured evidence labels Wikidata as a database, but operationally it behaves more like an external reconciliation service.
- Authentication and rate limits for the reconciliation service are not specified.
