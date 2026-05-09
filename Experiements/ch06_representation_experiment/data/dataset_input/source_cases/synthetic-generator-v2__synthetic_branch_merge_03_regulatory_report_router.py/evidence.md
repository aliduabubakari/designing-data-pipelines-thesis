# Regulatory Report Router Evidence Bundle

## Thesis Name

Regulatory Report Router

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router.py`
- pipeline name: `regulatory_report_router`

## Why This Case Was Selected

- representative branch-merge case with domain-specific routing in finance;
- useful for testing whether one shared input can feed alternative regulatory outputs that later converge;
- expands the queue with richer integration semantics than the simpler synthetic branch cases.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router.py.pipelinespec.json`

## Evidence Summary

- The pipeline reads a financial transaction CSV, checks account type, and routes transactions either to FATCA or IRS reporting.
- Both regulatory-report branches feed a final archive step.
- The evidence specifies a daily schedule beginning on `2024-01-01` and consistent retry settings across tasks.

## Known Ambiguities To Preserve

- The precise branch condition for account routing is described conceptually rather than as executable logic.
- The FATCA and IRS endpoints are named as external systems but not parameterized with connection details.
- Timezone, secrets, and archive-retention policy are not specified.
