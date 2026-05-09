# AirVisual Lat/Long Review Pipeline Evidence Bundle

## Thesis Name

AirVisual Lat/Long Review Pipeline

## Pipeline Identifier

- corpus pipeline id: `6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py`
- pipeline name: `airvisual_pipeline_lat_long_v1`

## Why This Case Was Selected

- representative original-corpus ETL pipeline with API extraction, JSON validation, and relational loading;
- useful for testing whether environmental monitoring integrations and dimension-table outputs are preserved;
- adds a compact linear AirVisual ingestion case to the ready-for-annotation queue.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py.pipelinespec.json`

## Evidence Summary

- The pipeline fetches hourly air-quality data from the AirVisual API using a fixed lat/long, writes a temporary JSON artifact, validates it, and loads transformed data into PostgreSQL dimension and fact tables.
- Mapping configuration files are explicitly referenced for pollution and weather code normalization.
- The evidence notes a duplicate check against the database before processing.

## Known Ambiguities To Preserve

- The exact duplicate-check implementation and whether it is part of `read_data_airvisual` or `load_data_airvisual_to_postgresql` is not explicit.
- The structured evidence is truncated before the final scheduling details and should not be overcompleted.
- Secret handling for the API key and database credentials is not fully specified.
