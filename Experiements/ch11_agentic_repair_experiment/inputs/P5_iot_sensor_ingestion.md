# IoT Sensor Data Ingestion and Alerting Pipeline

Pipeline Summary:
- Pipeline ID: iot_sensor_ingestion
- Name: sensor_ingestion_dag
- Target: The pipeline ingests IoT sensor readings from multiple device types (temperature, humidity, vibration, pressure), validates and cleanses the data, detects anomalies, enriches with device metadata, and loads processed readings into a time-series database while triggering alerts for anomalous readings.

Data Sources:
1. IoT sensor readings from Kafka topic `iot.sensor.readings` — JSON messages containing device_id, sensor_type, reading_value, unit, timestamp, battery_level
2. Device metadata from MongoDB collection `devices` — device_id, device_type, location, install_date, firmware_version, calibration_date, maintenance_schedule
3. Anomaly detection rules from PostgreSQL table `iot.alert_rules` — rule_id, sensor_type, condition, threshold_value, severity, cooldown_minutes
4. Weather API (external REST service) — provides current temperature and humidity for the device's location (used for context-aware validation)

Pipeline Tasks:
1. Consume sensor readings from Kafka (batch: 5-minute windows, up to 10,000 messages per batch)
2. Parse and validate JSON schema for each reading (required fields present, valid types, reasonable ranges)
3. Deduplicate readings by device_id + timestamp (keep latest within 1-second window)
4. Fetch device metadata from MongoDB for all device_ids in the current batch
5. Join readings with device metadata to enrich with location, firmware version, calibration status
6. Fetch current weather data from external API for each unique device location
7. Context-aware validation: flag readings where temperature differs from weather API by > 10°C or humidity by > 30%
8. Load anomaly detection rules from PostgreSQL
9. Evaluate each enriched reading against applicable anomaly rules (threshold-based: e.g., vibration > 5.0 mm/s, temperature > 85°C, pressure change > 2.0 psi/min)
10. Load validated and enriched readings into InfluxDB time-series database (measurement: sensor_readings, tags: device_id, sensor_type, location)
11. For readings that trigger anomaly rules: create alert record in PostgreSQL table `iot.alerts` with device_id, sensor_type, reading_value, rule_id, severity, timestamp
12. For critical-severity alerts: send notification via Slack webhook and PagerDuty integration
13. Update device battery status in MongoDB for devices with battery_level below 20% (mark for maintenance)
14. Archive raw Kafka messages to S3 (path: s3://iot-data/raw/{date}/{hour}/) for long-term storage

Dependencies:
- Task 2 depends on task 1
- Task 3 depends on task 2
- Tasks 4 and 6 run in parallel, both depending on task 3
- Task 5 depends on tasks 3 and 4
- Task 7 depends on tasks 5 and 6
- Task 8 runs in parallel with task 4 (no dependency on readings)
- Task 9 depends on tasks 7 and 8
- Task 10 depends on task 9
- Task 11 depends on task 9
- Task 12 depends on task 11
- Task 13 depends on task 3
- Task 14 depends on task 2

Schedule: Continuous (triggered by Kafka message threshold or 5-minute timer)
Retry policy: 2 retries with 2-minute delay for Kafka and API tasks, 1 retry for DB tasks
Timeouts: Kafka consume 5 min, API calls 2 min, DB operations 3 min, validation/processing 5 min
