# hive_script Evidence Bundle

## Thesis Name

hive_script

## Pipeline Identifier

- corpus pipeline id: `Tezz1999__Covid-19-Realtime-Stream__hive_connection.py`
- pipeline name: `hive_script`

## Why This Case Was Selected

- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;
- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;
- retained so the downstream code-generation stage has a complete OPOS set.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/Tezz1999__Covid-19-Realtime-Stream__hive_connection.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/Tezz1999__Covid-19-Realtime-Stream__hive_connection.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/Tezz1999__Covid-19-Realtime-Stream__hive_connection.py.pipelinespec.json`

## Evidence Summary

- Pipeline ID: Tezz1999__Covid-19-Realtime-Stream__hive_connection.py
- Name: hive_script
- Purpose: Execute Hive database operations including database creation, table creation, and data insertion
- Execution model: batch
- Topology pattern: linear
- Notes: Simple linear workflow with two steps: a shell command execution followed by Hive database operations
- Dependencies (directed edges):
- run_after_loop -> hive_script_task

## Known Ambiguities To Preserve

- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;
- connector authentication details and secret names should remain abstract unless the source names them directly;
- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.
