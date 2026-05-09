# Mahidol AQI Alert Pipeline Evidence Bundle

## Thesis Name

Mahidol AQI Alert Pipeline

## Pipeline Identifier

- corpus pipeline id: `6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py`
- pipeline name: `mahidol_aqi_pipeline_v2_alert_1`

## Why This Case Was Selected

- representative original-corpus alerting case with web-scraped AQI data and email notification;
- useful for testing whether partial or development-state pipelines can still be represented faithfully;
- adds an environmental alerting case with only one active executable step in the current evidence.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py.pipelinespec.json`

## Evidence Summary

- The evidence says earlier ETL steps exist conceptually, but only `alert_email` is active in the current workflow state.
- The active task reads preprocessed AQI JSON plus recipient and config files, then sends email alerts.
- The pipeline is described as development or testing oriented and manually triggered from `2025-03-20`.

## Known Ambiguities To Preserve

- Earlier tasks `t1`, `t2`, and `t3` are mentioned only indirectly and should not be reconstructed as active workflow components without stronger evidence.
- The underlying scrape and database load stages remain part of pipeline purpose but not of current active control flow.
- Credential handling for Gmail SMTP is not specified.
