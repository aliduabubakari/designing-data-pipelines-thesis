# Customer Data Quality Scoring Evidence Bundle

## Thesis Name

Customer Data Quality Scoring Pipeline

## Pipeline Identifier

- corpus pipeline id: `customer_data_quality_scoring_dag`
- pipeline name: `customer_dq_scoring_pipeline`

## Why This Case Was Selected

- representative fan-out/fan-in data-quality pipeline from the original corpus;
- useful for testing whether one cleaned dataset can feed parallel scoring and feature-engineering branches before reconvergence;
- adds parquet, CSV, and report-style outputs to the queue.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/customer_data_quality_scoring_dag/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/customer_data_quality_scoring_dag/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/customer_data_quality_scoring_dag.pipelinespec.json`

## Evidence Summary

- The pipeline generates synthetic customer data, explores it, cleans it, then splits into quality scoring and feature engineering before reconverging at a save-and-report step.
- The evidence uses parquet as the main intermediate storage format and exports a final CSV plus JSON report.
- The structure is a clear fan-out/fan-in case with one informational side branch for raw-data exploration.

## Known Ambiguities To Preserve

- The exploration step may be analytical-only and may not emit a durable artifact.
- The exact scoring rubric and engineered features are not specified.
- Schedule, timezone, and resource settings are not clearly defined in the available evidence.
