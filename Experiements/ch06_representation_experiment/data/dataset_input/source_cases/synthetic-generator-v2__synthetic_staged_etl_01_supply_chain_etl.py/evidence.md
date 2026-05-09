# Supply Chain Shipment ETL Evidence Bundle

## Thesis Name

Supply Chain Shipment ETL

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl.py`
- pipeline name: `supply_chain_shipment_etl`

## Why This Case Was Selected

- representative staged ETL case with multi-source extraction, unified transform, persistence, and notification;
- useful for testing whether multiple sibling extractors collapse correctly into a single transform stage;
- adds a domain with explicit vendor diversity and database persistence.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl.py.pipelinespec.json`

## Evidence Summary

- The pipeline ingests shipment files from three vendors, cleanses and normalizes them, loads consolidated data into an inventory database, and sends a summary email.
- The extract stage is structurally a fan-in into one transform task, followed by a linear load-and-notify tail.
- The evidence specifies a daily schedule beginning on `2024-01-01` and two retries with `PT5M` delay for executable tasks.

## Known Ambiguities To Preserve

- The exact enrichment source for location data is not named.
- Database table naming is described conceptually rather than as a fully qualified schema path.
- Timezone, secrets, and notification payload details are not specified.
