# Thesis Pipeline Name Mapping

This document maps the original corpus variant directory and extracted pipeline name to the thesis-specific name used in Chapter 4 and subsequent experiment reports. The descriptions are based on `C0_FULL_STRUCTURED.txt` files in `Experiements/dataset_corpus/pipeline_variants`.

| # | Thesis name | Original variant directory | Extracted pipeline name | Source | Topology | Steps | Complexity |
|---:|---|---|---|---|---|---:|---|
| 1 | AirVisual Local Air Quality Pipeline | `6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py` | `airvisual_pipeline_lat_long_v1` | Original | Linear | 3 | Moderate |
| 2 | Mahidol AQI Alert Pipeline | `6587093polakornming__RiskAlertPM25__mahidol_aqi_report_pipeline_alert.py` | `mahidol_aqi_pipeline_v2_alert_1` | Original | Linear | 1 | Moderate |
| 3 | Ensembl Genomic Data Import Pipeline | `Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py` | `etl_import_ensembl` | Original | Linear | 2 | Moderate |
| 4 | Mondo Ontology Import Pipeline | `Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_mondo.py` | `etl_import_mondo` | Original | Linear | 6 | Complex |
| 5 | Data Warehouse Segmentation Load Pipeline | `HaydarovAkbar__airflow_dag__main.py` | `WF_MAIN_DATASETS_LOAD_L2_TO_L2` | Original | Mixed | 10 | Very complex |
| 6 | Government Data Integration Pipeline | `M4TTRX__data-eng-project__global_dag.py` | `global_dag` | Original | Staged ETL | 24 | Very complex |
| 7 | Hive COVID Data Loading Pipeline | `Tezz1999__Covid-19-Realtime-Stream__hive_connection.py` | `hive_script` | Original | Linear | 2 | Simple |
| 8 | Healthcare PCD Data Integration Pipeline | `bcgov__medis-scheduler__PCD-ETL.py` | `pcd-etl` | Original | Fan-out/fan-in | 24 | Very complex |
| 9 | Customer Data Quality Scoring Pipeline | `customer_data_quality_scoring_dag` | `customer_dq_scoring_pipeline` | Synthetic | Fan-out/fan-in | 6 | Complex |
| 10 | Document Keyword Extraction Pipeline | `de_001_text_processing_keyword_extraction_from_documents` | `keyword_extraction_pipeline` | Synthetic | Linear | 6 | Moderate |
| 11 | Environmental Risk Monitoring Pipeline | `environmental_monitoring_pipeline` | `environmental_monitoring_network_v1` | Synthetic | Linear | 7 | Complex |
| 12 | Cloud Dataform Transformation Pipeline | `hejnal__dataform-training__dataform_dag_dynamic_vars.py` | `data-transformation-pipeline` | Original | Linear | 6 | Moderate |
| 13 | Snowflake ELT Alert Pipeline | `keeyong__airflow-bootcamp__run_elt_error.py` | `RunELT_Alert` | Original | Linear | 1 | Simple |
| 14 | Medical Facility Accessibility Pipeline | `medical_facility_accessibility_pipeline` | `medical_facility_accessibility_v1` | Synthetic | Linear | 5 | Moderate |
| 15 | Multilingual Review Enrichment Pipeline | `multilingual_product_review_pipeline` | `multilingual_product_review_analysis_v1` | Synthetic | Linear | 5 | Moderate |
| 16 | Airflow Metadata Cleanup Pipeline | `nazzang49__gcp-tutorials__airflow_db_cleanup.py` | `airflow_db_cleanup` | Original | Fan-out/fan-in | 14 | Very complex |
| 17 | Airflow Log Cleanup Pipeline | `peterbull__bodhi-cast__log_cleanup.py` | `airflow-log-cleanup` | Original | Fan-out/fan-in | 2 | Moderate |
| 18 | Supplier Entity Reconciliation Pipeline | `procurement_supplier_validation_pipeline` | `procurement_supplier_validation_v1` | Synthetic | Linear | 3 | Moderate |
| 19 | Magento Customer GraphQL Pipeline | `sivajik34__magento-airflow__magento_customer_graphql.py` | `magento_graphql_customer` | Original | Linear | 3 | Simple |
| 20 | Databricks Cluster Reuse Pipeline | `stikkireddy__databricks-reusable-job-clusters__example_dag.py` | `test_dbx_aws_dag_reuse` | Original | Branch/merge | 8 | Complex |
| 21 | Customer Data Quality Gate Pipeline | `synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate.py` | `Data Quality Gate` | Synthetic | Branch/merge | 6 | Complex |
| 22 | Fraud Detection Triage Pipeline | `synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py` | `fraud_detection_triage` | Synthetic | Branch/merge | 5 | Complex |
| 23 | Database Backup Strategy Selection Pipeline | `synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector.py` | `backup_strategy_selector` | Synthetic | Branch/merge | 6 | Complex |
| 24 | Regulatory Report Routing Pipeline | `synthetic-generator-v2__synthetic_branch_merge_03_regulatory_report_router.py` | `regulatory_report_router` | Synthetic | Branch/merge | 5 | Complex |
| 25 | Content Moderation Routing Pipeline | `synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline.py` | `content_moderation_pipeline` | Synthetic | Branch/merge | 5 | Complex |
| 26 | Multi-Region Ecommerce Analytics Pipeline | `synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py` | `multi_region_ecommerce_analytics` | Synthetic | Fan-out/fan-in | 11 | Very complex |
| 27 | Climate Data Fusion Pipeline | `synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py` | `climate_data_fusion_pipeline` | Synthetic | Fan-out/fan-in | 11 | Very complex |
| 28 | Retail Inventory Reconciliation Pipeline | `synthetic-generator-v2__synthetic_fan_out_fan_in_03_retail_inventory_reconciliation.py` | `retail_inventory_reconciliation` | Synthetic | Fan-out/fan-in | 10 | Very complex |
| 29 | Financial Portfolio Rebalancing Pipeline | `synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py` | `Financial Portfolio Rebalancing` | Synthetic | Fan-out/fan-in | 12 | Complex |
| 30 | Multi-Channel Marketing Campaign Pipeline | `synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py` | `multi_channel_marketing_campaign` | Synthetic | Fan-out only | 4 | Moderate |
| 31 | Environment Data Replication Pipeline | `synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py` | `database_replication_fanout` | Synthetic | Fan-out only | 4 | Moderate |
| 32 | Daily Sales Reporting Pipeline | `synthetic-generator-v2__synthetic_linear_01_report_generation.py` | `daily_sales_report` | Synthetic | Linear | 4 | Simple |
| 33 | Executive Sales Dashboard Dependency Pipeline | `synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py` | `executive_sales_dashboard` | Synthetic | Sensor-gated | 3 | Moderate |
| 34 | File Arrival Transaction Loading Pipeline | `synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher.py` | `file_arrival_watcher` | Synthetic | Sensor-gated | 3 | Moderate |
| 35 | Database Partition Incremental ETL Pipeline | `synthetic-generator-v2__synthetic_sensor_gated_02_database_partition_check.py` | `database_partition_check_etl` | Synthetic | Sensor-gated | 4 | Moderate |
| 36 | FTP Vendor Inventory Processing Pipeline | `synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py` | `ftp_vendor_inventory_processor` | Synthetic | Sensor-gated | 4 | Moderate |
| 37 | Healthcare Claims Processing Pipeline | `synthetic-generator-v2__synthetic_staged_etl_00_healthcare_claims_processing.py` | `Healthcare Claims Processing ETL Pipeline` | Synthetic | Staged ETL | 5 | Very complex |
| 38 | Supply Chain Shipment ETL Pipeline | `synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl.py` | `supply_chain_shipment_etl` | Synthetic | Staged ETL | 6 | Complex |
| 39 | Containerized Semantic Enrichment Pipeline | `synthetic_docker_pipeline_01_intertwino` | `pipeline_execution_dag` | Synthetic | Linear | 5 | Complex |
| 40 | User API to PostgreSQL Loading Pipeline | `technoavengers-com__airflow-training-private__assignment_template.py` | `assignment_solution` | Original | Linear | 4 | Simple |
