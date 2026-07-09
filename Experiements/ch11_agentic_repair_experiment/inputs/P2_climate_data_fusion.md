# Climate Data Fusion Pipeline

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py
- Name: climate_data_fusion_pipeline
- Purpose: Download weather-station data from five meteorological agencies, normalize each source independently, and merge the normalized outputs into one unified climate dataset.
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: climate
- Notes: This pipeline is intentionally useful as a structural benchmark because its correct branching and convergence pattern is explicit and easy to validate.

Control Flow:
- Entry points:
  - download_noaa
  - download_ecmwf
  - download_jma
  - download_metoffice
  - download_bom
- Dependencies:
  - download_noaa -> normalize_noaa
  - download_ecmwf -> normalize_ecmwf
  - download_jma -> normalize_jma
  - download_metoffice -> normalize_metoffice
  - download_bom -> normalize_bom
  - normalize_noaa -> merge_climate_data
  - normalize_ecmwf -> merge_climate_data
  - normalize_jma -> merge_climate_data
  - normalize_metoffice -> merge_climate_data
  - normalize_bom -> merge_climate_data

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=3` and `retry_delay=PT5M`

External Systems:
- ftp: NOAA FTP (ftp://noaa.gov/weather/stations.csv)
- http_api: ECMWF API (https://ecmwf.int/data/stations.csv)
- http_api: JMA API (https://jma.go.jp/weather/stations.csv)
- http_api: MetOffice API (https://metoffice.gov.uk/data/stations.csv)
- http_api: BOM API (https://bom.gov.au/observations/stations.csv)

Data Artifacts / Interfaces:
- file: `noaa_data.csv` (raw NOAA weather data)
- file: `ecmwf_data.csv` (raw ECMWF weather data)
- file: `jma_data.csv` (raw JMA weather data)
- file: `metoffice_data.csv` (raw MetOffice weather data)
- file: `bom_data.csv` (raw BOM weather data)
- file: `normalized_noaa_data.csv` (normalized NOAA data)
- file: `normalized_ecmwf_data.csv` (normalized ECMWF data)
- file: `normalized_jma_data.csv` (normalized JMA data)
- file: `normalized_metoffice_data.csv` (normalized MetOffice data)
- file: `normalized_bom_data.csv` (normalized BOM data)
- file: `unified_climate_dataset.parquet` (merged climate dataset)

Pipeline Steps:
1. download_noaa — download_noaa
  - Objective: Download NOAA weather-station CSV data.
  - Mechanism: python_callable
  - Inputs: none
  - Outputs: `noaa_data.csv`
  - Parameters: none observed
  - Integration refs: NOAA FTP
  - Failure handling: retries=3, retry_delay=PT5M
2. download_ecmwf — download_ecmwf
  - Objective: Download ECMWF weather-station CSV data.
  - Mechanism: python_callable
  - Inputs: none
  - Outputs: `ecmwf_data.csv`
  - Parameters: none observed
  - Integration refs: ECMWF API
  - Failure handling: retries=3, retry_delay=PT5M
3. download_jma — download_jma
  - Objective: Download JMA weather-station CSV data.
  - Mechanism: python_callable
  - Inputs: none
  - Outputs: `jma_data.csv`
  - Parameters: none observed
  - Integration refs: JMA API
  - Failure handling: retries=3, retry_delay=PT5M
4. download_metoffice — download_metoffice
  - Objective: Download MetOffice weather-station CSV data.
  - Mechanism: python_callable
  - Inputs: none
  - Outputs: `metoffice_data.csv`
  - Parameters: none observed
  - Integration refs: MetOffice API
  - Failure handling: retries=3, retry_delay=PT5M
5. download_bom — download_bom
  - Objective: Download BOM weather-station CSV data.
  - Mechanism: python_callable
  - Inputs: none
  - Outputs: `bom_data.csv`
  - Parameters: none observed
  - Integration refs: BOM API
  - Failure handling: retries=3, retry_delay=PT5M
6. normalize_noaa — normalize_noaa
  - Objective: Normalize NOAA data into the shared target format.
  - Mechanism: python_callable
  - Inputs: `noaa_data.csv`
  - Outputs: `normalized_noaa_data.csv`
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: retries=3, retry_delay=PT5M
7. normalize_ecmwf — normalize_ecmwf
  - Objective: Normalize ECMWF data into the shared target format.
  - Mechanism: python_callable
  - Inputs: `ecmwf_data.csv`
  - Outputs: `normalized_ecmwf_data.csv`
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: retries=3, retry_delay=PT5M
8. normalize_jma — normalize_jma
  - Objective: Normalize JMA data into the shared target format.
  - Mechanism: python_callable
  - Inputs: `jma_data.csv`
  - Outputs: `normalized_jma_data.csv`
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: retries=3, retry_delay=PT5M
9. normalize_metoffice — normalize_metoffice
  - Objective: Normalize MetOffice data into the shared target format.
  - Mechanism: python_callable
  - Inputs: `metoffice_data.csv`
  - Outputs: `normalized_metoffice_data.csv`
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: retries=3, retry_delay=PT5M
10. normalize_bom — normalize_bom
  - Objective: Normalize BOM data into the shared target format.
  - Mechanism: python_callable
  - Inputs: `bom_data.csv`
  - Outputs: `normalized_bom_data.csv`
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: retries=3, retry_delay=PT5M
11. merge_climate_data — merge_climate_data
  - Objective: Merge the normalized climate datasets into one unified output.
  - Mechanism: python_callable
  - Inputs: `normalized_noaa_data.csv`, `normalized_ecmwf_data.csv`, `normalized_jma_data.csv`, `normalized_metoffice_data.csv`, `normalized_bom_data.csv`
  - Outputs: `unified_climate_dataset.parquet`
  - Parameters: none observed
  - Integration refs: none
  - Failure handling: retries=3, retry_delay=PT5M

Assumptions / Unknowns:
- Start date observed in the structured evidence is `2024-01-01`.
- Timezone is unknown.
- Executor resource settings, environment variables, and secret references are unknown from the available evidence.
