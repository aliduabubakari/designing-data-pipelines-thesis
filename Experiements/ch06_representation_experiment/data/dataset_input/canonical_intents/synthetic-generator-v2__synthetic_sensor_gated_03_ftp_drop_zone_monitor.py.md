# FTP Drop-Zone Monitor

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py
- Name: ftp_vendor_inventory_processor
- Purpose: Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, and merge it with internal inventory records.
- Execution model: batch
- Topology pattern: sensor_gated
- Business domain: inventory
- Notes: This case combines a file-availability sensor with both file and table inputs in the downstream merge.

Control Flow:
- Entry points:
  - wait_for_ftp_file
- Dependencies:
  - wait_for_ftp_file -> download_vendor_file
  - download_vendor_file -> cleanse_vendor_data
  - cleanse_vendor_data -> merge_with_internal_inventory

Operational Context:
- Schedule type: cron
- Schedule expression: @daily
- Start date: 2024-01-01
- Catchup/backfill: false
- Retries/default retry policy: observed executable tasks use `retries=2` and `retry_delay=PT5M`

External Systems:
- ftp: FTP server
- database: internal inventory system

Data Artifacts / Interfaces:
- file: `vendor_inventory.csv`
- file: `/tmp/vendor_inventory.csv`
- signal: `file_detected`
- data: `cleansed_vendor_data`
- table: `internal inventory`
- table: `updated_internal_inventory`

Pipeline Steps:
1. wait_for_ftp_file — wait_for_ftp_file
  - Objective: Monitor the FTP server for the vendor inventory file.
  - Mechanism: wait_poll
  - Inputs: `vendor_inventory.csv`
  - Outputs: `file_detected`
  - Parameters: `poke_interval=30`, `timeout=300`
  - Integration refs: FTP server
  - Failure handling: retries=2, retry_delay=PT5M
2. download_vendor_file — download_vendor_file
  - Objective: Download the vendor inventory file from FTP.
  - Mechanism: python_callable
  - Inputs: `vendor_inventory.csv`
  - Outputs: `/tmp/vendor_inventory.csv`
  - Parameters: none observed
  - Integration refs: FTP server, filesystem
  - Failure handling: retries=2, retry_delay=PT5M
3. cleanse_vendor_data — cleanse_vendor_data
  - Objective: Clean null values and standardize the vendor inventory data.
  - Mechanism: python_callable
  - Inputs: `/tmp/vendor_inventory.csv`
  - Outputs: `cleansed_vendor_data`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: retries=2, retry_delay=PT5M
4. merge_with_internal_inventory — merge_with_internal_inventory
  - Objective: Merge the cleansed vendor inventory data with the internal inventory table.
  - Mechanism: python_callable
  - Inputs: `cleansed_vendor_data`, `internal inventory`
  - Outputs: `updated_internal_inventory`
  - Parameters: merge strategy unspecified
  - Integration refs: internal inventory database
  - Failure handling: retries=2, retry_delay=PT5M

Assumptions / Unknowns:
- FTP credentials, local staging path details, and merge policy are not fully specified in the structured evidence.
