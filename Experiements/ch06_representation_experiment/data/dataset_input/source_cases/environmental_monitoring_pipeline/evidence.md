# Environmental Monitoring Network Evidence Bundle

## Thesis Name

Environmental Monitoring Network

## Pipeline Identifier

- corpus pipeline id: `environmental_monitoring_pipeline`
- pipeline name: `environmental_monitoring_network_v1`

## Why This Case Was Selected

- representative original-corpus enrichment pipeline with multiple external APIs and containerized processing;
- useful for testing whether long linear enrichment chains preserve intermediate artifacts and integration references;
- broadens the next queue with environmental monitoring semantics rather than synthetic-only business flows.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/environmental_monitoring_pipeline/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/environmental_monitoring_pipeline/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/environmental_monitoring_pipeline.pipelinespec.json`

## Evidence Summary

- The pipeline formats station data, geocodes locations, fetches historical weather, classifies land use, retrieves population density, computes an environmental risk score, and saves an enriched output dataset.
- Every major stage is represented as a containerized processing step with file-based handoffs between stages.
- The evidence names four HTTP APIs and a chain of intermediate JSON artifacts culminating in a final enriched CSV.

## Known Ambiguities To Preserve

- The schedule is not clearly specified in the available structured evidence and should not be invented.
- Authentication details for the external APIs are not described.
- Runtime images, container registry coordinates, and resource allocations are not specified.
