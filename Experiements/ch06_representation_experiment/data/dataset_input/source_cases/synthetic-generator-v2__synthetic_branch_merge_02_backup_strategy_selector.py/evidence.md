# Backup Strategy Selector Evidence Bundle

## Thesis Name

Backup Strategy Selector

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector.py`
- pipeline name: `backup_strategy_selector`

## Why This Case Was Selected

- representative branch-merge maintenance pipeline with a day-of-week routing decision;
- useful for testing branch semantics around shell-command tasks and final verification;
- adds operational maintenance behavior rather than data integration behavior.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector.py.pipelinespec.json`

## Evidence Summary

- The pipeline starts a backup process, chooses full or incremental backup based on the execution date, verifies the produced backup, and finalizes the workflow.
- Full and incremental backup tasks are shell-based and converge at a shared verification task.
- The evidence specifies a daily schedule from `2024-01-01`.

## Known Ambiguities To Preserve

- The start and completion steps are placeholders with unknown execution semantics.
- The exact branch condition is described conceptually rather than as executable logic.
- Backup target storage details are not specified.
