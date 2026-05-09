# Upstream ETL Dependency Evidence Bundle

## Thesis Name

Upstream ETL Dependency

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py`
- pipeline name: `executive_sales_dashboard`

## Why This Case Was Selected

- representative sensor-gated case with an external workflow dependency;
- useful for testing whether wait conditions and post-gate linear processing survive representation;
- introduces cross-pipeline orchestration semantics to the next queue batch.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py.pipelinespec.json`

## Evidence Summary

- The pipeline waits for an upstream sales-aggregation workflow to complete successfully.
- After the wait gate, it loads aggregated sales data and generates an executive dashboard.
- The evidence specifies a daily schedule beginning on `2024-01-01`, explicit sensor timeout settings, and a standard retry profile.

## Known Ambiguities To Preserve

- The exact identifier and protocol for the external workflow dependency are not formalized beyond its name.
- Dashboard delivery destination and rendering medium are not specified.
- Timezone, secrets, and executor resource settings are not specified.
