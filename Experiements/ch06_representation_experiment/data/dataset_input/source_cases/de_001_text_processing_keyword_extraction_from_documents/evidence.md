# Keyword Extraction Pipeline Evidence Bundle

## Thesis Name

Keyword Extraction from Documents

## Pipeline Identifier

- corpus pipeline id: `de_001_text_processing_keyword_extraction_from_documents`
- pipeline name: `keyword_extraction_pipeline`

## Why This Case Was Selected

- representative original-corpus text-processing pipeline with parquet-based intermediates and a validation/reporting tail;
- useful for testing preservation of mixed fan-out/fan-in linearized ETL structures around feature extraction;
- adds a document-analysis case outside the infrastructure and environmental domains.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/de_001_text_processing_keyword_extraction_from_documents/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/de_001_text_processing_keyword_extraction_from_documents/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/de_001_text_processing_keyword_extraction_from_documents.pipelinespec.json`

## Evidence Summary

- The pipeline generates synthetic documents, explores them, cleans them, extracts keyword features, validates the results, and writes a final report.
- Intermediate state is passed through parquet files in `/tmp/airflow_processing`.
- The control flow includes one observational branch from generation to exploration and a converging report stage after feature extraction and validation.

## Known Ambiguities To Preserve

- The exploration step may be analytical-only and may not emit a durable artifact.
- The exact report file name pattern is truncated in the structured evidence snippet.
- Schedule details are not visible in the extracted structured summary.
