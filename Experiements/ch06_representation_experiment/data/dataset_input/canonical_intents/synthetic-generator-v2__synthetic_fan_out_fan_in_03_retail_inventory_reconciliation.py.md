# Retail Inventory Reconciliation

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_03_retail_inventory_reconciliation.py
- Name: retail_inventory_reconciliation
- Purpose: Fetch inventory extracts from four warehouses, normalize SKU formats, reconcile discrepancies across all inventories, and generate both discrepancy and final summary reports.
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: retail
- Notes: The structured dependency evidence appears noisier than expected; the intended fan-out/fan-in shape is clearer than the exact dependency list.

Control Flow:
- Entry points:
  - fetch_north_warehouse_csv
  - fetch_south_warehouse_csv
  - fetch_east_warehouse_csv
  - fetch_west_warehouse_csv
- Dependencies:
  - fetch_north_warehouse_csv -> normalize_north_skus
  - fetch_south_warehouse_csv -> normalize_south_skus
  - fetch_east_warehouse_csv -> normalize_east_skus
  - fetch_west_warehouse_csv -> normalize_west_skus
  - normalize_north_skus -> reconcile_all_inventories
  - normalize_south_skus -> reconcile_all_inventories
  - normalize_east_skus -> reconcile_all_inventories
  - normalize_west_skus -> reconcile_all_inventories
  - reconcile_all_inventories -> generate_final_report

Operational Context:
- Schedule type: unknown
- Schedule expression: unknown
- Catchup/backfill: unknown

External Systems:
- other: warehouse management system

Data Artifacts / Interfaces:
- file: `warehouse_north_inventory.csv`
- file: `warehouse_south_inventory.csv`
- file: `warehouse_east_inventory.csv`
- file: `warehouse_west_inventory.csv`
- file: `normalized_north_inventory.csv`
- file: `normalized_south_inventory.csv`
- file: `normalized_east_inventory.csv`
- file: `normalized_west_inventory.csv`
- file: `inventory_discrepancies_report.csv`
- file: `retail_inventory_reconciliation_final.pdf`

Pipeline Steps:
1. fetch_north_warehouse_csv — fetch_north_warehouse_csv
  - Objective: Fetch the north warehouse inventory CSV.
  - Mechanism: python_callable
  - Inputs: none observed
  - Outputs: `warehouse_north_inventory.csv`
  - Parameters: none observed
  - Integration refs: warehouse management system
  - Failure handling: unknown
2. fetch_south_warehouse_csv — fetch_south_warehouse_csv
  - Objective: Fetch the south warehouse inventory CSV.
  - Mechanism: python_callable
  - Inputs: none observed
  - Outputs: `warehouse_south_inventory.csv`
  - Parameters: none observed
  - Integration refs: warehouse management system
  - Failure handling: unknown
3. fetch_east_warehouse_csv — fetch_east_warehouse_csv
  - Objective: Fetch the east warehouse inventory CSV.
  - Mechanism: python_callable
  - Inputs: none observed
  - Outputs: `warehouse_east_inventory.csv`
  - Parameters: none observed
  - Integration refs: warehouse management system
  - Failure handling: unknown
4. fetch_west_warehouse_csv — fetch_west_warehouse_csv
  - Objective: Fetch the west warehouse inventory CSV.
  - Mechanism: python_callable
  - Inputs: none observed
  - Outputs: `warehouse_west_inventory.csv`
  - Parameters: none observed
  - Integration refs: warehouse management system
  - Failure handling: unknown
5. normalize_north_skus — normalize_north_skus
  - Objective: Normalize north-warehouse SKU formats.
  - Mechanism: python_callable
  - Inputs: `warehouse_north_inventory.csv`
  - Outputs: `normalized_north_inventory.csv`
  - Parameters: SKU normalization logic unspecified
  - Integration refs: none observed
  - Failure handling: unknown
6. normalize_south_skus — normalize_south_skus
  - Objective: Normalize south-warehouse SKU formats.
  - Mechanism: python_callable
  - Inputs: `warehouse_south_inventory.csv`
  - Outputs: `normalized_south_inventory.csv`
  - Parameters: SKU normalization logic unspecified
  - Integration refs: none observed
  - Failure handling: unknown
7. normalize_east_skus — normalize_east_skus
  - Objective: Normalize east-warehouse SKU formats.
  - Mechanism: python_callable
  - Inputs: `warehouse_east_inventory.csv`
  - Outputs: `normalized_east_inventory.csv`
  - Parameters: SKU normalization logic unspecified
  - Integration refs: none observed
  - Failure handling: unknown
8. normalize_west_skus — normalize_west_skus
  - Objective: Normalize west-warehouse SKU formats.
  - Mechanism: python_callable
  - Inputs: `warehouse_west_inventory.csv`
  - Outputs: `normalized_west_inventory.csv`
  - Parameters: SKU normalization logic unspecified
  - Integration refs: none observed
  - Failure handling: unknown
9. reconcile_all_inventories — reconcile_all_inventories
  - Objective: Compare normalized warehouse inventories and detect discrepancies.
  - Mechanism: python_callable
  - Inputs: `normalized_north_inventory.csv`, `normalized_south_inventory.csv`, `normalized_east_inventory.csv`, `normalized_west_inventory.csv`
  - Outputs: `inventory_discrepancies_report.csv`
  - Parameters: reconciliation logic unspecified
  - Integration refs: none observed
  - Failure handling: unknown
10. generate_final_report — generate_final_report
  - Objective: Generate the final reconciliation report and recommendations.
  - Mechanism: python_callable
  - Inputs: `inventory_discrepancies_report.csv`
  - Outputs: `retail_inventory_reconciliation_final.pdf`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: unknown

Assumptions / Unknowns:
- The exact dependency list in the structured evidence includes likely redundant cross-links. This canonical intent preserves the intended one-fetch/one-normalizer fan-out and documents the ambiguity in the evidence bundle.
