from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="synthetic_generator_v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["finance", "portfolio", "rebalancing"],
    description="Financial Portfolio Rebalancing - Fetch holdings from five brokerage accounts, analyze portfolios, aggregate results, and generate trade orders",
) as dag:
    
    def fetch_brokerage_holdings(brokerage_id: str, **context) -> dict:
        """Fetch holdings from a brokerage account via HTTP API."""
        # Simulate API call to brokerage
        api_url = f"https://api.brokerage.com/v1/accounts/{brokerage_id}/holdings"
        
        # In a real implementation, you would use proper authentication
        headers = {"Authorization": "Bearer YOUR_API_TOKEN"}
        
        try:
            response = requests.get(api_url, headers=headers, timeout=30)
            response.raise_for_status()
            holdings_data = response.json()
            
            # Store the data in XCom for downstream tasks
            task_instance = context["task_instance"]
            task_instance.xcom_push(key=f"holdings_data_{brokerage_id}", value=holdings_data)
            
            return holdings_data
        except requests.RequestException as e:
            raise Exception(f"Failed to fetch holdings for {brokerage_id}: {str(e)}")
    
    def analyze_portfolio(holdings_data: dict, portfolio_id: int, **context) -> dict:
        """Analyze portfolio holdings."""
        # Simulate portfolio analysis
        analysis = {
            "portfolio_id": portfolio_id,
            "total_value": sum(holding.get("value", 0) for holding in holdings_data.get("holdings", [])),
            "asset_allocation": {},
            "risk_score": 0.5,
            "rebalance_needed": False,
            "analysis_timestamp": datetime.utcnow().isoformat(),
        }
        
        # Store analysis in XCom
        task_instance = context["task_instance"]
        task_instance.xcom_push(key=f"portfolio_analysis_{portfolio_id}", value=analysis)
        
        return analysis
    
    def aggregate_and_rebalance(**context) -> dict:
        """Aggregate all portfolio analyses and compute rebalancing trades."""
        task_instance = context["task_instance"]
        
        # Collect all portfolio analyses
        analyses = []
        for i in range(1, 6):
            analysis = task_instance.xcom_pull(
                task_ids=f"analyze_portfolio_{i}",
                key=f"portfolio_analysis_{i}"
            )
            if analysis:
                analyses.append(analysis)
        
        # Compute aggregate metrics
        total_value = sum(analysis["total_value"] for analysis in analyses)
        avg_risk_score = sum(analysis["risk_score"] for analysis in analyses) / len(analyses)
        
        # Generate rebalancing plan
        rebalancing_plan = {
            "total_portfolio_value": total_value,
            "average_risk_score": avg_risk_score,
            "target_allocation": {
                "stocks": 0.6,
                "bonds": 0.3,
                "cash": 0.1,
            },
            "current_allocation": {
                "stocks": 0.55,
                "bonds": 0.35,
                "cash": 0.1,
            },
            "rebalancing_trades": [
                {
                    "symbol": "VTI",
                    "action": "BUY",
                    "quantity": 10,
                    "reason": "Increase stock allocation",
                },
                {
                    "symbol": "BND",
                    "action": "SELL",
                    "quantity": 5,
                    "reason": "Decrease bond allocation",
                },
            ],
            "plan_timestamp": datetime.utcnow().isoformat(),
        }
        
        # Store rebalancing plan in XCom
        task_instance.xcom_push(key="rebalancing_plan", value=rebalancing_plan)
        
        return rebalancing_plan
    
    def generate_trade_orders(**context) -> str:
        """Generate trade orders from the rebalancing plan."""
        task_instance = context["task_instance"]
        rebalancing_plan = task_instance.xcom_pull(
            task_ids="aggregate_and_rebalance",
            key="rebalancing_plan"
        )
        
        if not rebalancing_plan:
            raise Exception("No rebalancing plan found")
        
        # Create DataFrame from trades
        trades_df = pd.DataFrame(rebalancing_plan["rebalancing_trades"])
        
        # Generate filename with date
        execution_date = context["execution_date"].strftime("%Y-%m-%d")
        filename = f"trade_orders_{execution_date}.csv"
        
        # Save to file (in a real implementation, you might save to a specific directory)
        output_path = os.path.join("/tmp", filename)
        trades_df.to_csv(output_path, index=False)
        
        # Store filename in XCom
        task_instance.xcom_push(key="trade_orders_file", value=filename)
        
        return filename
    
    # Fetch holdings tasks (with retry configuration)
    fetch_brokerage_holdings_1 = PythonOperator(
        task_id="fetch_brokerage_holdings_1",
        python_callable=fetch_brokerage_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_001"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    fetch_brokerage_holdings_2 = PythonOperator(
        task_id="fetch_brokerage_holdings_2",
        python_callable=fetch_brokerage_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_002"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    fetch_brokerage_holdings_3 = PythonOperator(
        task_id="fetch_brokerage_holdings_3",
        python_callable=fetch_brokerage_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_003"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    fetch_brokerage_holdings_4 = PythonOperator(
        task_id="fetch_brokerage_holdings_4",
        python_callable=fetch_brokerage_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_004"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    fetch_brokerage_holdings_5 = PythonOperator(
        task_id="fetch_brokerage_holdings_5",
        python_callable=fetch_brokerage_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_005"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Analyze portfolio tasks
    analyze_portfolio_1 = PythonOperator(
        task_id="analyze_portfolio_1",
        python_callable=analyze_portfolio,
        op_kwargs={"portfolio_id": 1},
    )
    
    analyze_portfolio_2 = PythonOperator(
        task_id="analyze_portfolio_2",
        python_callable=analyze_portfolio,
        op_kwargs={"portfolio_id": 2},
    )
    
    analyze_portfolio_3 = PythonOperator(
        task_id="analyze_portfolio_3",
        python_callable=analyze_portfolio,
        op_kwargs={"portfolio_id": 3},
    )
    
    analyze_portfolio_4 = PythonOperator(
        task_id="analyze_portfolio_4",
        python_callable=analyze_portfolio,
        op_kwargs={"portfolio_id": 4},
    )
    
    analyze_portfolio_5 = PythonOperator(
        task_id="analyze_portfolio_5",
        python_callable=analyze_portfolio,
        op_kwargs={"portfolio_id": 5},
    )
    
    # Aggregate and rebalance task
    aggregate_and_rebalance = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_rebalance,
    )
    
    # Generate trade orders task
    generate_trade_orders = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders,
    )
    
    # Define dependencies (fan-out/fan-in pattern)
    fetch_brokerage_holdings_1 >> analyze_portfolio_1
    fetch_brokerage_holdings_2 >> analyze_portfolio_2
    fetch_brokerage_holdings_3 >> analyze_portfolio_3
    fetch_brokerage_holdings_4 >> analyze_portfolio_4
    fetch_brokerage_holdings_5 >> analyze_portfolio_5
    
    # Fan-in to aggregate
    [analyze_portfolio_1, analyze_portfolio_2, analyze_portfolio_3, analyze_portfolio_4, analyze_portfolio_5] >> aggregate_and_rebalance
    
    # Final step
    aggregate_and_rebalance >> generate_trade_orders