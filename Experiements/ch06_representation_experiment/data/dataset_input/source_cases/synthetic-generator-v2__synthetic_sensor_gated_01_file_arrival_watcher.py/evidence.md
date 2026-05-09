# File Arrival Watcher Evidence Bundle

## Thesis Name

File Arrival Watcher

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher.py`
- pipeline name: `file_arrival_watcher`

## Why This Case Was Selected

- representative sensor-gated case centered on file-arrival detection;
- useful for testing preservation of sensor parameters, templated file paths, and database loading;
- complements the external-workflow gate with a storage-triggered gate.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher.py.pipelinespec.json`

## Evidence Summary

- The pipeline waits for a dated transaction CSV to arrive, validates its schema, and loads validated data into PostgreSQL.
- The sensor uses explicit `poke_interval`, `timeout`, and `mode` settings.
- The evidence specifies a daily schedule beginning on `2024-01-01` and a standard retry profile.

## Known Ambiguities To Preserve

- The schema-validation rules are not enumerated.
- Database table constraints and load mode are not specified.
- Timezone, credentials, and resource settings are not specified.
