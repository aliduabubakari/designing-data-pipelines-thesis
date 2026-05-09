# Data Replication Fan-Out Pipeline Evidence Bundle

## Thesis Name

Data Replication to Environments Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py`
- pipeline name: `database_replication_fanout`

## Why This Case Was Selected

- representative fan-out-only case with no join after replication;
- useful for testing whether independent parallel destinations remain independent in the representation;
- adds shell-command execution and database-to-database replication semantics to the evaluation pool.

## Source Evidence Used

1. Chapter 4 corpus framing in `/Users/abubakarialidu/Desktop/Plan for thesis/Ch04_Corpus_Running_Cases_and_Experimental_Design.tex`
2. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py/C0_FULL_STRUCTURED.txt`
3. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py/specs/C0.json`
4. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py.pipelinespec.json`

## Evidence Summary

- The pipeline first dumps a production database snapshot to CSV.
- The resulting snapshot is copied independently to development, staging, and QA databases.
- There is no synchronization point after the three copy operations.
- The evidence specifies a daily schedule, `2024-01-01` start date, and shell-command mechanisms for all steps.

## Known Ambiguities To Preserve

- The exact database engine and transfer tool are not specified.
- Secret references for source and target databases are not provided.
- Timezone and resource settings are not specified.
