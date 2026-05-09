from __future__ import annotations

import json
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

def analyze_portfolio_data(holdings_data: str, account_id: str) -> dict:
    """Analyze portfolio holdings for a single account."""
    try:
        # Parse holdings data (assuming JSON format)
        holdings = json.loads(holdings_data) if isinstance(holdings_data, str) else holdings_data
        
        # Simple portfolio analysis - calculate total value and asset allocation
        total_value = sum(item.get("value", 0) for item in holdings)
        asset_allocation = {}
        
        for item in holdings:
            asset_class = item.get("asset_class", "unknown")
            asset_allocation[asset_class] = asset_allocation.get(asset_class, 0) + item.get("value", 0)
        
        # Calculate percentages
        allocation_percentages = {
            asset_class: (value / total_value * 100) if total_value > 0 else 0
            for asset_class, value in asset_allocation.items()
        }
        
        analysis = {
            "account_id": account_id,
            "total_value": total_value,
            "asset_allocation": allocation_percentages,
            "holdings_count": len(holdings),
            "analysis_timestamp": datetime.utcnow().isoformat()
        }
        
        return analysis
    except Exception as e:
        raise ValueError(f"Failed to analyze portfolio for account {account_id}: {str(e)}")

def aggregate_and_create_rebalancing_plan(**kwargs) -> dict:
    """Aggregate all portfolio analyses and create rebalancing plan."""
    ti = kwargs["ti"]
    
    # Pull all portfolio analyses from XCom
    analyses = []
    for i in range(1, 6):
        analysis = ti.xcom_pull(task_ids=f"analyze_portfolio_{i}")
        if analysis:
            analyses.append(analysis)
    
    if not analyses:
        raise ValueError("No portfolio analyses found")
    
    # Calculate aggregate metrics
    total_portfolio_value = sum(analysis["total_value"] for analysis in analyses)
    aggregate_allocation = {}
    
    for analysis in analyses:
        for asset_class, percentage in analysis["asset_allocation"].items():
            value = analysis["total_value"] * percentage / 100
            aggregate_allocation[asset_class] = aggregate_allocation.get(asset_class, 0) + value
    
    # Target allocation (example: 60% stocks, 30% bonds, 10% cash)
    target_allocation = {
        "stocks": 0.60,
        "bonds": 0.30,
        "cash": 0.10
    }
    
    # Calculate rebalancing trades
    rebalancing_plan = {
        "total_portfolio_value": total_portfolio_value,
        "current_allocation": {
            asset_class: (value / total_portfolio_value * 100) if total_portfolio_value > 0 else 0
            for asset_class, value in aggregate_allocation.items()
        },
        "target_allocation": {k: v * 100 for k, v in target_allocation.items()},
        "trades": []
    }
    
    # Generate trades for each asset class
    for asset_class, target_pct in target_allocation.items():
        current_value = aggregate_allocation.get(asset_class, 0)
        target_value = total_portfolio_value * target_pct
        trade_value = target_value - current_value
        
        if abs(trade_value) > 100:  # Only trade if difference > $100
            rebalancing_plan["trades"].append({
                "asset_class": asset_class,
                "action": "buy" if trade_value > 0 else "sell",
                "value": abs(trade_value),
                "target_percentage": target_pct * 100
            })
    
    return rebalancing_plan

def generate_trade_orders_file(rebalancing_plan: str) -> str:
    """Generate CSV file with trade orders."""
    try:
        plan = json.loads(rebalancing_plan) if isinstance(rebalancing_plan, str) else rebalancing_plan
        execution_date = datetime.utcnow().strftime("%Y-%m-%d")
        
        # Create DataFrame from trades
        trades_data = []
        for trade in plan.get("trades", []):
            trades_data.append({
                "date": execution_date,
                "asset_class": trade["asset_class"],
                "action": trade["action"],
                "value": trade["value"],
                "target_percentage": trade["target_percentage"]
            })
        
        df = pd.DataFrame(trades_data)
        
        # Generate filename
        filename = f"/tmp/trade_orders_{execution_date}.csv"
        
        # Save to CSV
        df.to_csv(filename, index=False)
        
        return filename
    except Exception as e:
        raise ValueError(f"Failed to generate trade orders file: {str(e)}")

with DAG(
    dag_id="synthetic_generator_v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing",
    dag_display_name="Financial Portfolio Rebalancing",
    description="Fetch holdings from five brokerage accounts, analyze each portfolio independently, aggregate the results into a rebalancing plan, and generate trade orders.",
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["finance", "portfolio", "rebalancing"],
) as dag:
    
    # Fetch holdings tasks (parallel)
    fetch_brokerage_holdings_1 = HttpOperator(
        task_id="fetch_brokerage_holdings_1",
        http_conn_id="brokerage_api_default",
        endpoint="/holdings",
        method="GET",
        data={"brokerage_id": "BROKERAGE_001"},
        headers={"Content-Type": "application/json"},
        retries=2,
        retry_delay=timedelta(minutes=5),
        do_xcom_push=True,
    )
    
    fetch_brokerage_holdings_2 = HttpOperator(
        task_id="fetch_brokerage_holdings_2",
        http_conn_id="brokerage_api_default",
        endpoint="/holdings",
        method="GET",
        data={"brokerage_id": "BROKERAGE_002"},
        headers={"Content-Type": "application/json"},
        retries=2,
        retry_delay=timedelta(minutes=5),
        do_xcom_push=True,
    )
    
    fetch_brokerage_holdings_3 = HttpOperator(
        task_id="fetch_brokerage_holdings_3",
        http_conn_id="brokerage_api_default",
        endpoint="/holdings",
        method="GET",
        data={"brokerage_id": "BROKERAGE_003"},
        headers={"Content-Type": "application/json"},
        retries=2,
        retry_delay=timedelta(minutes=5),
        do_xcom_push=True,
    )
    
    fetch_brokerage_holdings_4 = HttpOperator(
        task_id="fetch_brokerage_holdings_4",
        http_conn_id="brokerage_api_default",
        endpoint="/holdings",
        method="GET",
        data={"brokerage_id": "BROKERAGE_004"},
        headers={"Content-Type": "application/json"},
        retries=2,
        retry_delay=timedelta(minutes=5),
        do_xcom_push=True,
    )
    
    fetch_brokerage_holdings_5 = HttpOperator(
        task_id="fetch_brokerage_holdings_5",
        http_conn_id="brokerage_api_default",
        endpoint="/holdings",
        method="GET",
        data={"brokerage_id": "BROKERAGE_005"},
        headers={"Content-Type": "application/json"},
        retries=2,
        retry_delay=timedelta(minutes=5),
        do_xcom_push=True,
    )
    
    # Analyze portfolio tasks (parallel)
    analyze_portfolio_1 = PythonOperator(
        task_id="analyze_portfolio_1",
        python_callable=analyze_portfolio_data,
        op_kwargs={
            "holdings_data": "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_1') }}",
            "account_id": "BROKERAGE_001"
        },
    )
    
    analyze_portfolio_2 = PythonOperator(
        task_id="analyze_portfolio_2",
        python_callable=analyze_portfolio_data,
        op_kwargs={
            "holdings_data": "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_2') }}",
            "account_id": "BROKERAGE_002"
        },
    )
    
    analyze_portfolio_3 = PythonOperator(
        task_id="analyze_portfolio_3",
        python_callable=analyze_portfolio_data,
        op_kwargs={
            "holdings_data": "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_3') }}",
            "account_id": "BROKERAGE_003"
        },
    )
    
    analyze_portfolio_4 = PythonOperator(
        task_id="analyze_portfolio_4",
        python_callable=analyze_portfolio_data,
        op_kwargs={
            "holdings_data": "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_4') }}",
            "account_id": "BROKERAGE_004"
        },
    )
    
    analyze_portfolio_5 = PythonOperator(
        task_id="analyze_portfolio_5",
        python_callable=analyze_portfolio_data,
        op_kwargs={
            "holdings_data": "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_5') }}",
            "account_id": "BROKERAGE_005"
        },
    )
    
    # Aggregate and rebalance task
    aggregate_and_rebalance = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_create_rebalancing_plan,
    )
    
    # Generate trade orders task
    generate_trade_orders = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders_file,
        op_kwargs={
            "rebalancing_plan": "{{ ti.xcom_pull(task_ids='aggregate_and_rebalance') }}"
        },
    )
    
    # Set up dependencies
    fetch_brokerage_holdings_1 >> analyze_portfolio_1
    fetch_brokerage_holdings_2 >> analyze_portfolio_2
    fetch_brokerage_holdings_3 >> analyze_portfolio_3
    fetch_brokerage_holdings_4 >> analyze_portfolio_4
    fetch_brokerage_holdings_5 >> analyze_portfolio_5
    
    [analyze_portfolio_1, analyze_portfolio_2, analyze_portfolio_3, analyze_portfolio_4, analyze_portfolio_5] >> aggregate_and_rebalance
    
    aggregate_and_rebalance >> generate_trade_orders