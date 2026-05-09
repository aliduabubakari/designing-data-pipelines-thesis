from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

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
    def fetch_brokerage_holdings(brokerage_id: str, **kwargs) -> dict:
        """Fetch holdings from a brokerage account via HTTP API."""
        # Simulate API call to brokerage
        api_url = f"https://api.brokerage.com/v1/holdings/{brokerage_id}"
        headers = {"Authorization": "Bearer API_TOKEN"}  # In production, use Airflow Connections
        
        try:
            response = requests.get(api_url, headers=headers, timeout=30)
            response.raise_for_status()
            holdings_data = response.json()
            
            # Push to XCom for downstream tasks
            kwargs["ti"].xcom_push(key=f"holdings_data_{brokerage_id}", value=holdings_data)
            return holdings_data
        except requests.RequestException as e:
            raise Exception(f"Failed to fetch holdings for {brokerage_id}: {str(e)}")

    def analyze_portfolio(brokerage_id: str, **kwargs) -> dict:
        """Analyze portfolio holdings."""
        # Pull holdings data from XCom
        holdings_data = kwargs["ti"].xcom_pull(
            task_ids=f"fetch_brokerage_holdings_{brokerage_id.split('_')[-1]}",
            key=f"holdings_data_{brokerage_id}"
        )
        
        if not holdings_data:
            raise ValueError(f"No holdings data found for {brokerage_id}")
        
        # Simulate portfolio analysis
        analysis = {
            "brokerage_id": brokerage_id,
            "total_value": sum(holding.get("value", 0) for holding in holdings_data.get("holdings", [])),
            "asset_allocation": {},
            "risk_score": 0.5,  # Placeholder
            "rebalance_needed": True,
            "analysis_timestamp": datetime.utcnow().isoformat()
        }
        
        # Push analysis to XCom
        kwargs["ti"].xcom_push(key=f"portfolio_analysis_{brokerage_id}", value=analysis)
        return analysis

    def aggregate_and_rebalance(**kwargs) -> dict:
        """Aggregate all portfolio analyses and compute rebalancing trades."""
        # Pull all portfolio analyses
        analyses = []
        for i in range(1, 6):
            brokerage_id = f"BROKERAGE_00{i}"
            analysis = kwargs["ti"].xcom_pull(
                task_ids=f"analyze_portfolio_{i}",
                key=f"portfolio_analysis_{brokerage_id}"
            )
            if analysis:
                analyses.append(analysis)
        
        if len(analyses) != 5:
            raise ValueError(f"Expected 5 analyses, got {len(analyses)}")
        
        # Simulate aggregation and rebalancing logic
        total_value = sum(analysis["total_value"] for analysis in analyses)
        rebalancing_plan = {
            "total_portfolio_value": total_value,
            "target_allocation": {
                "stocks": 0.6,
                "bonds": 0.3,
                "cash": 0.1
            },
            "current_allocation": {
                "stocks": 0.55,
                "bonds": 0.35,
                "cash": 0.1
            },
            "rebalancing_trades": [
                {
                    "brokerage_id": analysis["brokerage_id"],
                    "action": "buy" if analysis["total_value"] / total_value < 0.2 else "sell",
                    "symbol": "VTI",
                    "quantity": 10,
                    "estimated_value": 1000
                }
                for analysis in analyses
            ],
            "plan_timestamp": datetime.utcnow().isoformat()
        }
        
        # Push rebalancing plan to XCom
        kwargs["ti"].xcom_push(key="rebalancing_plan", value=rebalancing_plan)
        return rebalancing_plan

    def generate_trade_orders(**kwargs) -> str:
        """Generate trade orders from the rebalancing plan."""
        # Pull rebalancing plan from XCom
        rebalancing_plan = kwargs["ti"].xcom_pull(
            task_ids="aggregate_and_rebalance",
            key="rebalancing_plan"
        )
        
        if not rebalancing_plan:
            raise ValueError("No rebalancing plan found")
        
        # Generate CSV content
        execution_date = kwargs["ds"]
        filename = f"trade_orders_{execution_date}.csv"
        
        csv_content = "brokerage_id,action,symbol,quantity,estimated_value\n"
        for trade in rebalancing_plan["rebalancing_trades"]:
            csv_content += f"{trade['brokerage_id']},{trade['action']},{trade['symbol']},{trade['quantity']},{trade['estimated_value']}\n"
        
        # Write to file (in production, use proper file storage)
        output_path = os.path.join("/tmp", filename)
        with open(output_path, "w") as f:
            f.write(csv_content)
        
        # Push filename to XCom
        kwargs["ti"].xcom_push(key="trade_orders_file", value=filename)
        return filename

    # Create fetch tasks with specific retry configuration
    fetch_tasks = []
    for i in range(1, 6):
        task = PythonOperator(
            task_id=f"fetch_brokerage_holdings_{i}",
            python_callable=fetch_brokerage_holdings,
            op_kwargs={"brokerage_id": f"BROKERAGE_00{i}"},
            retries=2,
            retry_delay=timedelta(minutes=5),
        )
        fetch_tasks.append(task)

    # Create analysis tasks
    analysis_tasks = []
    for i in range(1, 6):
        task = PythonOperator(
            task_id=f"analyze_portfolio_{i}",
            python_callable=analyze_portfolio,
            op_kwargs={"brokerage_id": f"BROKERAGE_00{i}"},
        )
        analysis_tasks.append(task)

    # Create aggregation task
    aggregate_task = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_rebalance,
    )

    # Create trade order generation task
    generate_orders_task = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders,
    )

    # Set up dependencies (fan-out/fan-in pattern)
    for fetch_task, analysis_task in zip(fetch_tasks, analysis_tasks):
        fetch_task >> analysis_task

    # All analysis tasks feed into aggregation
    for analysis_task in analysis_tasks:
        analysis_task >> aggregate_task

    # Aggregation feeds into trade order generation
    aggregate_task >> generate_orders_task