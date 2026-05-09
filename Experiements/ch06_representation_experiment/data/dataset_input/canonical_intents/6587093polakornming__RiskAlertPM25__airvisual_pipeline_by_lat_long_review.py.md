# AirVisual Lat/Long Review Pipeline

Pipeline Summary:
- Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
- Name: airvisual_pipeline_lat_long_v1
- Purpose: Fetch hourly air-quality data from the AirVisual API for a fixed location, validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
- Execution model: batch
- Topology pattern: linear
- Business domain: environmental_monitoring
- Notes: The pipeline references local mapping files for pollution and weather-code normalization and appears to guard against duplicate inserts.

Control Flow:
- Entry points:
  - get_airvisual_data_hourly
- Dependencies:
  - get_airvisual_data_hourly -> read_data_airvisual
  - read_data_airvisual -> load_data_airvisual_to_postgresql

Operational Context:
- Schedule type: unknown
- Schedule expression: unknown
- Catchup/backfill: unknown
- Retries/default retry policy: observed API extraction task uses `retries=2` with `retry_delay=5 minutes`

External Systems:
- http_api: AirVisual API (`http://api.airvisual.com/v2/nearest_city`)
- database: PostgreSQL (`postgres_conn`)
- filesystem: local configuration and temp-file storage

Data Artifacts / Interfaces:
- file: `config/config.conf` (configuration file with API key and runtime settings)
- file: `/opt/airflow/data/tmp_airvisual.json` (temporary API response JSON)
- file: `/opt/airflow/config/mapping_main_pollution.json` (pollution mapping configuration)
- file: `/opt/airflow/config/mapping_weather_code.json` (weather-code mapping configuration)
- table: `factairvisualtable`
- table: `dimDateTimeTable`
- table: `dimLocationTable`
- table: `dimMainPollutionTable`

Pipeline Steps:
1. get_airvisual_data_hourly — get_airvisual_data_hourly
  - Objective: Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
  - Mechanism: python_callable
  - Inputs: `config/config.conf`
  - Outputs: `/opt/airflow/data/tmp_airvisual.json`
  - Parameters: `CITY=Salaya`, `STATE=Nakhon Pathom`, `COUNTRY=Thailand`, `LATITUDE=13.79059242`, `LONGITUDE=100.32622308`
  - Integration refs: AirVisual API, filesystem
  - Failure handling: retries=2, retry_delay=5 minutes
2. read_data_airvisual — read_data_airvisual
  - Objective: Read and validate the downloaded JSON data structure.
  - Mechanism: python_callable
  - Inputs: `/opt/airflow/data/tmp_airvisual.json`
  - Outputs: `validated_airvisual_data`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: unknown
3. load_data_airvisual_to_postgresql — load_data_airvisual_to_postgresql
  - Objective: Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
  - Mechanism: python_callable
  - Inputs: `/opt/airflow/data/tmp_airvisual.json`, `/opt/airflow/config/mapping_main_pollution.json`, `/opt/airflow/config/mapping_weather_code.json`
  - Outputs: `factairvisualtable`, `dimDateTimeTable`, `dimLocationTable`, `dimMainPollutionTable`
  - Parameters: duplicate-check behavior observed conceptually
  - Integration refs: PostgreSQL, filesystem
  - Failure handling: unknown

Assumptions / Unknowns:
- The schedule section is intentionally left unknown because it is truncated in the retrieved structured evidence.
- Database credentials, API secret handling, and the exact duplicate-check logic are not specified.
