# Financial Portfolio Rebalancing Evidence Bundle

## Thesis Name

Financial Portfolio Rebalancing

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py`
- pipeline name: `Financial Portfolio Rebalancing`

## Why This Case Was Selected

- representative finance fan-out/fan-in case with five parallel brokerage pulls and one shared rebalancing stage;
- useful for testing repeated parallel substructures and aggregation semantics;
- adds a portfolio-analysis domain case with parameterized repeated components.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py.pipelinespec.json`

## Evidence Summary

- The pipeline fetches holdings from five brokerage accounts, analyzes each portfolio independently, aggregates the results into a rebalancing decision, and generates trade orders.
- The evidence includes account-specific `brokerage_id` parameters and a final CSV of trade orders.
- This is a clean repeated-pattern parallel case followed by one convergence point.

## Known Ambiguities To Preserve

- The exact optimization strategy used during aggregation is not specified.
- Brokerage API authentication and rate-limit details are not included in the structured evidence.
