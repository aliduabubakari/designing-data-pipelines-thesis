# Multi-Region E-Commerce Analytics Evidence Bundle

## Thesis Name

Multi-Region E-Commerce Analytics Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py`
- pipeline name: `multi_region_ecommerce_analytics`

## Why This Case Was Selected

- representative fan-out/fan-in case distinct from climate fusion because it uses region-specific parameterization and explicit start/end markers;
- useful for testing whether aggregation semantics survive across parallel regional branches;
- adds region-tagged parameters and global reporting output to the corpus.

## Source Evidence Used

1. Chapter 4 corpus framing in `/Users/abubakarialidu/Desktop/Plan for thesis/Ch04_Corpus_Running_Cases_and_Experimental_Design.tex`
2. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py/C0_FULL_STRUCTURED.txt`
3. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py/specs/C0.json`
4. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py.pipelinespec.json`

## Evidence Summary

- The pipeline starts with a control marker, fans out to four regional ingestion steps, converts each region to USD independently, then aggregates into one global report.
- The evidence includes region-specific parameters for the ingestion and conversion stages.
- The workflow ends with a terminal marker after global aggregation.
- The evidence specifies a daily schedule beginning on `2024-01-01`.

## Known Ambiguities To Preserve

- The start and end markers have no explicit execution mechanism in the evidence.
- The regional sales databases are grouped under one abstract external system rather than named individually.
- Timezone, secrets, and resource settings are not specified.
