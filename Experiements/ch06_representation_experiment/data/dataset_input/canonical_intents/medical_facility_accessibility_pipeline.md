# Medical Facility Accessibility Pipeline

Pipeline Summary:
- Pipeline ID: medical_facility_accessibility_pipeline
- Name: medical_facility_accessibility_v1
- Purpose: Format medical facility data, geocode facility addresses, compute distance to public transport and residential zones, and save an enriched accessibility dataset.
- Execution model: batch
- Topology pattern: linear
- Business domain: urban_planning
- Notes: This is a geospatial enrichment chain with containerized tasks and GeoJSON side inputs.

Control Flow:
- Entry points:
  - load_and_modify_facilities
- Dependencies:
  - load_and_modify_facilities -> geocode_facilities
  - geocode_facilities -> calc_distance_public_transport
  - calc_distance_public_transport -> calc_distance_residential
  - calc_distance_residential -> save_accessibility_data

Operational Context:
- Schedule type: unknown
- Schedule expression: unknown
- Catchup/backfill: unknown
- Retries/default retry policy: observed executable tasks use `retries=1`

External Systems:
- http_api: HERE Maps API (`geocodingHere`)
- filesystem: local medical-facility workspace under `/tmp/medical/data`

Data Artifacts / Interfaces:
- file: `facilities.csv`
- file: `table_data_2.json`
- file: `reconciled_table_2.json`
- file: `distance_pt_2.json`
- file: `column_extended_2.json`
- file: `enriched_data_2.csv`
- file: `transport_stops.geojson`
- file: `residential_areas.geojson`

Pipeline Steps:
1. load_and_modify_facilities — load_and_modify_facilities
  - Objective: Ingest and format medical facility data from CSV into structured JSON.
  - Mechanism: container_run
  - Inputs: `facilities.csv`
  - Outputs: `table_data_2.json`
  - Parameters: `dataset_id=2`, `table_name=JOT_`
  - Integration refs: filesystem
  - Failure handling: retries=1
2. geocode_facilities — geocode_facilities
  - Objective: Geocode facility addresses using the HERE Maps API.
  - Mechanism: container_run
  - Inputs: `table_data_2.json`
  - Outputs: `reconciled_table_2.json`
  - Parameters: `dataset_id=2`, `column_name=address`, `reconciliator_id=geocodingHere`
  - Integration refs: HERE Maps API
  - Failure handling: retries=1
3. calc_distance_public_transport — calc_distance_public_transport
  - Objective: Compute distance from facilities to the nearest public transport stops.
  - Mechanism: container_run
  - Inputs: `reconciled_table_2.json`, `transport_stops.geojson`
  - Outputs: `distance_pt_2.json`
  - Parameters: `extender_id=spatialDistanceCalculator`, `target_layer=public_transport`, `output_column=distance_to_pt`
  - Integration refs: filesystem
  - Failure handling: retries=1
4. calc_distance_residential — calc_distance_residential
  - Objective: Compute distance from facilities to residential zones.
  - Mechanism: container_run
  - Inputs: `distance_pt_2.json`, `residential_areas.geojson`
  - Outputs: `column_extended_2.json`
  - Parameters: residential-distance calculation observed conceptually
  - Integration refs: filesystem
  - Failure handling: retries=1
5. save_accessibility_data — save_accessibility_data
  - Objective: Save the final enriched accessibility dataset.
  - Mechanism: container_run
  - Inputs: `column_extended_2.json`
  - Outputs: `enriched_data_2.csv`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=1

Assumptions / Unknowns:
- The schedule and HERE authentication settings are not explicit in the visible structured evidence.
- The exact spatial-calculation backend is not specified.
