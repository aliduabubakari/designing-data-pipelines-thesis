# data-transformation-pipeline Evidence Bundle

## Thesis Name

data-transformation-pipeline

## Pipeline Identifier

- corpus pipeline id: `hejnal__dataform-training__dataform_dag_dynamic_vars.py`
- pipeline name: `data-transformation-pipeline`

## Why This Case Was Selected

- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;
- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;
- retained so the downstream code-generation stage has a complete OPOS set.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/hejnal__dataform-training__dataform_dag_dynamic_vars.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/hejnal__dataform-training__dataform_dag_dynamic_vars.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/hejnal__dataform-training__dataform_dag_dynamic_vars.py.pipelinespec.json`

## Evidence Summary

- Pipeline ID: hejnal__dataform-training__dataform_dag_dynamic_vars.py
- Name: data-transformation-pipeline
- Purpose: Data transformation pipeline using Google Cloud Dataform for data processing with parameter parsing, compilation, workflow invocation, and state monitoring
- Execution model: batch
- Topology pattern: linear
- Notes: Pipeline processes data using Google Cloud Dataform with dynamic parameter injection
- Dependencies (directed edges):
- start -> parse_input_params

## Known Ambiguities To Preserve

- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;
- connector authentication details and secret names should remain abstract unless the source names them directly;
- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.
