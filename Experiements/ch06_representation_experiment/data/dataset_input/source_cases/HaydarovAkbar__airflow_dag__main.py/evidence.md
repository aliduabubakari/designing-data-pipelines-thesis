# WF_MAIN_DATASETS_LOAD_L2_TO_L2 Evidence Bundle

## Thesis Name

WF_MAIN_DATASETS_LOAD_L2_TO_L2

## Pipeline Identifier

- corpus pipeline id: `HaydarovAkbar__airflow_dag__main.py`
- pipeline name: `WF_MAIN_DATASETS_LOAD_L2_TO_L2`

## Why This Case Was Selected

- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;
- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;
- retained so the downstream code-generation stage has a complete OPOS set.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/HaydarovAkbar__airflow_dag__main.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/HaydarovAkbar__airflow_dag__main.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/HaydarovAkbar__airflow_dag__main.py.pipelinespec.json`

## Evidence Summary

- Pipeline ID: HaydarovAkbar__airflow_dag__main.py
- Name: WF_MAIN_DATASETS_LOAD_L2_TO_L2
- Purpose: Main workflow for loading datasets from DWH L2 to L2 with segmentation processing and SAP integration
- Execution model: batch
- Topology pattern: mixed
- Business domain: data_warehouse
- Notes: Includes wait conditions, parallel execution, and failure notifications
- Dependencies (directed edges):

## Known Ambiguities To Preserve

- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;
- connector authentication details and secret names should remain abstract unless the source names them directly;
- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.
