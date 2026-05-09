# Environmental Monitoring Network

Pipeline Summary:
- Pipeline ID: environmental_monitoring_pipeline
- Name: environmental_monitoring_network_v1
- Purpose: Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores and save a final dataset.
- Execution model: batch
- Topology pattern: linear
- Business domain: environmental_monitoring
- Notes: This case is a long enrichment chain with containerized steps and multiple external APIs.

Control Flow:
- Entry points:
  - load_and_modify_stations
- Dependencies:
  - load_and_modify_stations -> geocode_stations
  - geocode_stations -> fetch_historical_weather
  - fetch_historical_weather -> classify_land_use
  - classify_land_use -> fetch_population_density
  - fetch_population_density -> calculate_risk_score
  - calculate_risk_score -> save_environmental_dataset

Operational Context:
- Schedule type: unknown
- Schedule expression: unknown
- Catchup/backfill: unknown
- Retries/default retry policy: observed executable tasks use `retries=1`

External Systems:
- http_api: HERE Geocoding API (`geocodingHere`)
- http_api: OpenMeteo API
- http_api: Geoapify API
- http_api: WorldPop API
- filesystem: local station-data workspace

Data Artifacts / Interfaces:
- file: `stations.csv` (input station dataset)
- file: `table_data_2.json` (formatted station records)
- file: `reconciled_table_2.json` (geocoded station records)
- file: `open_meteo_2.json` (weather-enriched records)
- file: `land_use_2.json` (land-use classified records)
- file: `pop_density_2.json` (population-density enriched records)
- file: `column_extended_2.json` (risk-scored records)
- file: `enriched_data_2.csv` (final enriched dataset)

Pipeline Steps:
1. load_and_modify_stations — load_and_modify_stations
  - Objective: Ingest and format station data from CSV into a structured JSON form.
  - Mechanism: container_run
  - Inputs: `stations.csv`
  - Outputs: `table_data_2.json`
  - Parameters: `dataset_id=2`, `date_column=installation_date`, `table_name=JOT_`
  - Integration refs: filesystem
  - Failure handling: retries=1
2. geocode_stations — geocode_stations
  - Objective: Geocode station locations using the HERE API.
  - Mechanism: container_run
  - Inputs: `table_data_2.json`
  - Outputs: `reconciled_table_2.json`
  - Parameters: `column_name=location`, `reconciliator_id=geocodingHere`, `dataset_id=2`
  - Integration refs: HERE Geocoding API
  - Failure handling: retries=1
3. fetch_historical_weather — fetch_historical_weather
  - Objective: Fetch historical weather data for the station locations.
  - Mechanism: container_run
  - Inputs: `reconciled_table_2.json`
  - Outputs: `open_meteo_2.json`
  - Parameters: observed latitude and longitude column settings
  - Integration refs: OpenMeteo API
  - Failure handling: retries=1
4. classify_land_use — classify_land_use
  - Objective: Classify the surrounding land use for each station.
  - Mechanism: container_run
  - Inputs: `open_meteo_2.json`
  - Outputs: `land_use_2.json`
  - Parameters: observed spatial lookup configuration implied by the evidence
  - Integration refs: Geoapify API
  - Failure handling: retries=1
5. fetch_population_density — fetch_population_density
  - Objective: Add population-density context for each station.
  - Mechanism: container_run
  - Inputs: `land_use_2.json`
  - Outputs: `pop_density_2.json`
  - Parameters: none fully specified beyond file routing
  - Integration refs: WorldPop API
  - Failure handling: retries=1
6. calculate_risk_score — calculate_risk_score
  - Objective: Compute a composite environmental risk score.
  - Mechanism: container_run
  - Inputs: `pop_density_2.json`
  - Outputs: `column_extended_2.json`
  - Parameters: scoring formula unspecified
  - Integration refs: none observed
  - Failure handling: retries=1
7. save_environmental_dataset — save_environmental_dataset
  - Objective: Materialize the final enriched environmental dataset.
  - Mechanism: container_run
  - Inputs: `column_extended_2.json`
  - Outputs: `enriched_data_2.csv`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=1

Assumptions / Unknowns:
- The evidence does not clearly specify a recurring schedule and it should remain unspecified.
- Authentication details, image references, and resource settings for the containerized services are unknown.
- The precise risk-scoring formula is not given.
