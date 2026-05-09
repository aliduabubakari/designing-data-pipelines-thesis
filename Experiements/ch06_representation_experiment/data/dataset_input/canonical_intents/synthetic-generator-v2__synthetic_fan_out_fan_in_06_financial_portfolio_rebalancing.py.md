# Financial Portfolio Rebalancing

Pipeline Summary:
- Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py
- Name: Financial Portfolio Rebalancing
- Purpose: Fetch holdings from five brokerage accounts, analyze each portfolio independently, aggregate the results into a rebalancing plan, and generate trade orders.
- Execution model: batch
- Topology pattern: fan_out_fan_in
- Business domain: finance
- Notes: This is a clean repeated-pattern parallel workflow followed by one aggregate decision stage.

Control Flow:
- Entry points:
  - fetch_brokerage_holdings_1
  - fetch_brokerage_holdings_2
  - fetch_brokerage_holdings_3
  - fetch_brokerage_holdings_4
  - fetch_brokerage_holdings_5
- Dependencies:
  - fetch_brokerage_holdings_1 -> analyze_portfolio_1
  - fetch_brokerage_holdings_2 -> analyze_portfolio_2
  - fetch_brokerage_holdings_3 -> analyze_portfolio_3
  - fetch_brokerage_holdings_4 -> analyze_portfolio_4
  - fetch_brokerage_holdings_5 -> analyze_portfolio_5
  - analyze_portfolio_1 -> aggregate_and_rebalance
  - analyze_portfolio_2 -> aggregate_and_rebalance
  - analyze_portfolio_3 -> aggregate_and_rebalance
  - analyze_portfolio_4 -> aggregate_and_rebalance
  - analyze_portfolio_5 -> aggregate_and_rebalance
  - aggregate_and_rebalance -> generate_trade_orders

Operational Context:
- Schedule type: unknown
- Schedule expression: unknown
- Catchup/backfill: unknown
- Retries/default retry policy: observed fetch tasks use `retries=2` and `retry_delay=5 minutes`

External Systems:
- http_api: brokerage API

Data Artifacts / Interfaces:
- data: `holdings_data_1`
- data: `holdings_data_2`
- data: `holdings_data_3`
- data: `holdings_data_4`
- data: `holdings_data_5`
- data: `portfolio_analysis_1`
- data: `portfolio_analysis_2`
- data: `portfolio_analysis_3`
- data: `portfolio_analysis_4`
- data: `portfolio_analysis_5`
- file: `trade_orders_{date}.csv`

Pipeline Steps:
1. fetch_brokerage_holdings_1 — fetch_brokerage_holdings_1
  - Objective: Retrieve holdings from brokerage account `BROKERAGE_001`.
  - Mechanism: python_callable
  - Inputs: brokerage account parameter
  - Outputs: `holdings_data_1`
  - Parameters: `brokerage_id=BROKERAGE_001`
  - Integration refs: brokerage API
  - Failure handling: retries=2, retry_delay=5 minutes
2. fetch_brokerage_holdings_2 — fetch_brokerage_holdings_2
  - Objective: Retrieve holdings from brokerage account `BROKERAGE_002`.
  - Mechanism: python_callable
  - Inputs: brokerage account parameter
  - Outputs: `holdings_data_2`
  - Parameters: `brokerage_id=BROKERAGE_002`
  - Integration refs: brokerage API
  - Failure handling: retries=2, retry_delay=5 minutes
3. fetch_brokerage_holdings_3 — fetch_brokerage_holdings_3
  - Objective: Retrieve holdings from brokerage account `BROKERAGE_003`.
  - Mechanism: python_callable
  - Inputs: brokerage account parameter
  - Outputs: `holdings_data_3`
  - Parameters: `brokerage_id=BROKERAGE_003`
  - Integration refs: brokerage API
  - Failure handling: retries=2, retry_delay=5 minutes
4. fetch_brokerage_holdings_4 — fetch_brokerage_holdings_4
  - Objective: Retrieve holdings from brokerage account `BROKERAGE_004`.
  - Mechanism: python_callable
  - Inputs: brokerage account parameter
  - Outputs: `holdings_data_4`
  - Parameters: `brokerage_id=BROKERAGE_004`
  - Integration refs: brokerage API
  - Failure handling: retries=2, retry_delay=5 minutes
5. fetch_brokerage_holdings_5 — fetch_brokerage_holdings_5
  - Objective: Retrieve holdings from brokerage account `BROKERAGE_005`.
  - Mechanism: python_callable
  - Inputs: brokerage account parameter
  - Outputs: `holdings_data_5`
  - Parameters: `brokerage_id=BROKERAGE_005`
  - Integration refs: brokerage API
  - Failure handling: retries=2, retry_delay=5 minutes
6. analyze_portfolio_1 — analyze_portfolio_1
  - Objective: Analyze the holdings from account 1.
  - Mechanism: python_callable
  - Inputs: `holdings_data_1`
  - Outputs: `portfolio_analysis_1`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown
7. analyze_portfolio_2 — analyze_portfolio_2
  - Objective: Analyze the holdings from account 2.
  - Mechanism: python_callable
  - Inputs: `holdings_data_2`
  - Outputs: `portfolio_analysis_2`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown
8. analyze_portfolio_3 — analyze_portfolio_3
  - Objective: Analyze the holdings from account 3.
  - Mechanism: python_callable
  - Inputs: `holdings_data_3`
  - Outputs: `portfolio_analysis_3`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown
9. analyze_portfolio_4 — analyze_portfolio_4
  - Objective: Analyze the holdings from account 4.
  - Mechanism: python_callable
  - Inputs: `holdings_data_4`
  - Outputs: `portfolio_analysis_4`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown
10. analyze_portfolio_5 — analyze_portfolio_5
  - Objective: Analyze the holdings from account 5.
  - Mechanism: python_callable
  - Inputs: `holdings_data_5`
  - Outputs: `portfolio_analysis_5`
  - Parameters: none observed
  - Integration refs: none observed
  - Failure handling: unknown
11. aggregate_and_rebalance — aggregate_and_rebalance
  - Objective: Aggregate all portfolio analyses and compute rebalancing trades.
  - Mechanism: python_callable
  - Inputs: `portfolio_analysis_1`, `portfolio_analysis_2`, `portfolio_analysis_3`, `portfolio_analysis_4`, `portfolio_analysis_5`
  - Outputs: `rebalancing_plan`
  - Parameters: optimization strategy unspecified
  - Integration refs: none observed
  - Failure handling: unknown
12. generate_trade_orders — generate_trade_orders
  - Objective: Generate trade orders from the rebalancing plan.
  - Mechanism: python_callable
  - Inputs: `rebalancing_plan`
  - Outputs: `trade_orders_{date}.csv`
  - Parameters: none observed
  - Integration refs: filesystem
  - Failure handling: unknown

Assumptions / Unknowns:
- Schedule, brokerage authentication, and portfolio optimization logic are not explicit in the visible structured evidence.
