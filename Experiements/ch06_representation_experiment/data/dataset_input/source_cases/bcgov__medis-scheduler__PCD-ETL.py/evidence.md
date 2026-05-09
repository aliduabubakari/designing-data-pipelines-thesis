# pcd-etl Evidence Bundle

## Thesis Name

pcd-etl

## Pipeline Identifier

- corpus pipeline id: `bcgov__medis-scheduler__PCD-ETL.py`
- pipeline name: `pcd-etl`

## Why This Case Was Selected

- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;
- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;
- retained so the downstream code-generation stage has a complete OPOS set.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/bcgov__medis-scheduler__PCD-ETL.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/bcgov__medis-scheduler__PCD-ETL.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/bcgov__medis-scheduler__PCD-ETL.py.pipelinespec.json`

## Evidence Summary

- Pipeline ID: bcgov__medis-scheduler__PCD-ETL.py
- Name: pcd-etl
- Purpose: ETL pipeline for PCD data with multiple HTTP API calls and Kubernetes job, ending with email notification
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: healthcare
- Notes: Pipeline extracts PCD data via HTTP APIs, processes with Kubernetes job, and sends email notifications on success/failure
- Dependencies (directed edges):

## Known Ambiguities To Preserve

- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;
- connector authentication details and secret names should remain abstract unless the source names them directly;
- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.
