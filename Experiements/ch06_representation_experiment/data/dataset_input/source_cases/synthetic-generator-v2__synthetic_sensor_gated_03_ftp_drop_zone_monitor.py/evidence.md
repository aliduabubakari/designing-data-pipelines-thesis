# FTP Drop-Zone Monitor Evidence Bundle

## Thesis Name

FTP Drop-Zone Monitor

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py`
- pipeline name: `ftp_vendor_inventory_processor`

## Why This Case Was Selected

- representative sensor-gated integration case with FTP monitoring and downstream merge logic;
- useful for testing whether file-availability sensors and external inventory merges are preserved;
- adds an FTP-centered case that differs from database and API gate patterns.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py.pipelinespec.json`

## Evidence Summary

- The pipeline waits for a vendor inventory file on an FTP server, downloads it, cleanses nulls, and merges the result into an internal inventory table.
- The sensor uses explicit polling and timeout parameters and the overall schedule is daily from `2024-01-01`.
- Inputs and outputs include both file artifacts and a database table.

## Known Ambiguities To Preserve

- FTP credentials and download path details are not specified.
- The merge strategy against the internal inventory system is not described beyond the final objective.
