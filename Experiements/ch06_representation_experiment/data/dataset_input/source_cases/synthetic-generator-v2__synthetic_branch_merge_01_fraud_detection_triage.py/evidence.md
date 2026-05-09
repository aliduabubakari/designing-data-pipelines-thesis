# Fraud Detection Triage Pipeline Evidence Bundle

## Thesis Name

Fraud Detection Triage Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py`
- pipeline name: `fraud_detection_triage`

## Why This Case Was Selected

- representative branch-merge case with one decision point and two downstream routes;
- useful for testing whether routing structure survives canonical intent writing and later extraction;
- expands the corpus beyond the three pilot topologies with a decision-heavy control-flow pattern.

## Source Evidence Used

1. Chapter 4 corpus and running-case framing in `/Users/abubakarialidu/Desktop/Plan for thesis/Ch04_Corpus_Running_Cases_and_Experimental_Design.tex`
2. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py/C0_FULL_STRUCTURED.txt`
3. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py/specs/C0.json`
4. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py.pipelinespec.json`

## Evidence Summary

- The pipeline ingests a daily transaction CSV batch, computes a risk score, and then branches by routing decision.
- One branch sends transactions to manual review, while the other auto-approves low-risk cases.
- The two routes join at a shared notification step.
- The available evidence specifies a daily schedule beginning on `2024-01-01` and a simple retry policy for each executable step.

## Known Ambiguities To Preserve

- The concrete threshold logic behind the routing decision is not specified.
- No explicit external fraud-scoring service is named in the evidence.
- Timezone, secrets, and executor-specific resource settings are not specified.
