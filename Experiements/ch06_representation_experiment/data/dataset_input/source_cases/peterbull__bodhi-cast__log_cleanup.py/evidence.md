# airflow-log-cleanup Evidence Bundle

## Thesis Name

airflow-log-cleanup

## Pipeline Identifier

- corpus pipeline id: `peterbull__bodhi-cast__log_cleanup.py`
- pipeline name: `airflow-log-cleanup`

## Why This Case Was Selected

- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;
- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;
- retained so the downstream code-generation stage has a complete OPOS set.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/peterbull__bodhi-cast__log_cleanup.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/peterbull__bodhi-cast__log_cleanup.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/peterbull__bodhi-cast__log_cleanup.py.pipelinespec.json`

## Evidence Summary

- Pipeline ID: peterbull__bodhi-cast__log_cleanup.py
- Name: airflow-log-cleanup
- Purpose: Periodically clean out task logs to prevent them from growing too large
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: infrastructure_maintenance
- Notes: Maintenance workflow for log cleanup with parallel execution for multiple workers
- Dependencies (directed edges):

## Known Ambiguities To Preserve

- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;
- connector authentication details and secret names should remain abstract unless the source names them directly;
- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.
