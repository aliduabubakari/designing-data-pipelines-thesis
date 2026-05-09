# Medical Facility Accessibility Pipeline Evidence Bundle

## Thesis Name

Medical Facility Accessibility Pipeline

## Pipeline Identifier

- corpus pipeline id: `medical_facility_accessibility_pipeline`
- pipeline name: `medical_facility_accessibility_v1`

## Why This Case Was Selected

- representative geospatial enrichment case with containerized steps and distance calculations;
- useful for testing whether multi-stage geocoding and spatial-analytics semantics are preserved;
- adds urban-planning and accessibility analysis to the corpus queue.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/medical_facility_accessibility_pipeline/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/medical_facility_accessibility_pipeline/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/medical_facility_accessibility_pipeline.pipelinespec.json`

## Evidence Summary

- The pipeline loads facility CSV data, geocodes addresses with HERE Maps, calculates distance to public transport and residential zones, and saves an enriched accessibility dataset.
- Intermediate state is materialized through JSON files and geospatial side inputs in GeoJSON format.
- All major stages are containerized and file-based.

## Known Ambiguities To Preserve

- The schedule is not visible in the retrieved structured summary and should remain unspecified unless found elsewhere.
- The precise spatial calculation library and threshold logic are not specified.
- Authentication details for HERE Maps are not explicit.
