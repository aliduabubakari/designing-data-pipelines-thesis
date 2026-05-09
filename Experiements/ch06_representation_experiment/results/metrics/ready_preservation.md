| Pipeline | Run | Task F1 | Edge F1 | I/O F1 | Integration F1 |
|---|---:|---:|---:|---:|---:|
| M4TTRX__data-eng-project__global_dag.py | run02 | 100.0 | 100.0 | 100.0 | 100.0 |
| synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py | run04 | 100.0 | 100.0 | 87.2 | 90.9 |
| synthetic_docker_pipeline_01_intertwino | run01 | 100.0 | 100.0 | 100.0 | 100.0 |

Missing predictions:
| Pipeline | Reason |
|---|---|
| synthetic-generator-v2__synthetic_branch_merge_01_fraud_detection_triage.py | No valid run found |
| synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py | No valid run found |
| synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py | No valid run found |
| synthetic-generator-v2__synthetic_sensor_gated_02_database_partition_check.py | No valid run found |
| synthetic-generator-v2__synthetic_staged_etl_00_healthcare_claims_processing.py | No valid run found |
