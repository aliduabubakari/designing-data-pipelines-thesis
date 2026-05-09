# Data Quality Gate Pipeline Evidence Bundle

## Thesis Name

Data Quality Gate Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py`
- pipeline name: `data_quality_gate`

## Why This Case Was Selected

- representative branch-merge case centered on data-quality routing;
- useful for testing whether quarantine and alert behavior survives canonical intent writing;
- adds a business-facing quality-control topology to the corpus queue.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py.pipelinespec.json`

## Evidence Summary

- The pipeline ingests a customer CSV batch, computes a quality decision, and routes records either to production loading or to quarantine.
- The quarantine route also emits an email alert before both paths converge on cleanup.
- The evidence specifies a daily schedule beginning on `2024-01-01` and a light retry policy for each executable step.

## Known Ambiguities To Preserve

- The exact scoring logic and threshold used by the quality decision are not specified.
- The quarantine storage target is described conceptually, not as a named external system.
- Timezone, secret references, and executor-specific resources are not specified.
