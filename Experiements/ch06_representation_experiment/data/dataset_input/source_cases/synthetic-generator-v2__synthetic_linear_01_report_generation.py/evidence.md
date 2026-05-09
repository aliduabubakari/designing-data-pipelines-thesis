# Daily Sales Report Evidence Bundle

## Thesis Name

Daily Sales Report Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_linear_01_report_generation.py`
- pipeline name: `daily_sales_report`

## Why This Case Was Selected

- representative linear case with SQL extraction, file transformation, report rendering, and email delivery;
- useful for testing whether sequential artifact handoffs survive canonical intent writing;
- adds one compact reporting pipeline with mixed data and file outputs.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_linear_01_report_generation.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_linear_01_report_generation.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_linear_01_report_generation.py.pipelinespec.json`

## Evidence Summary

- The pipeline queries daily sales from PostgreSQL, writes a CSV, generates a PDF chart, and emails both artifacts to management.
- The evidence specifies a daily schedule beginning on `2024-01-01` and includes an observed SQL query plus email parameters.
- The case is structurally linear with no branching or parallelism.

## Known Ambiguities To Preserve

- The rendering library and PDF chart style are not specified.
- Database connection details beyond PostgreSQL are not enumerated.
- Timezone, credentials, and resource settings are not specified.
