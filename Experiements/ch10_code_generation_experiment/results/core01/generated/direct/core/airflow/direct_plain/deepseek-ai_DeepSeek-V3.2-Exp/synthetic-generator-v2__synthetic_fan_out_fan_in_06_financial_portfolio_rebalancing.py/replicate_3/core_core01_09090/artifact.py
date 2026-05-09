import json
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id="synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing",
    description="Financial Portfolio Rebalancing",
    schedule_interval=None,  # Unknown schedule, set to None
    start_date=datetime(2023, 1, 1),
    catchup=False,  # Unknown, set to False
    default_args=default_args,
    tags=["finance", "fan_out_fan_in"],
) as dag:

    # Helper functions for the pipeline steps
    def fetch_brokerage_holdings(brokerage_id: str):
        """
        Simulate fetching holdings from a brokerage API.
        In a real scenario, this would make an HTTP request to the brokerage API.
        """
        # Placeholder for actual API call
        # response = requests.get(f"https://api.brokerage.com/accounts/{brokerage_id}/holdings")
        # holdings = response.json()
        holdings = {
            "brokerage_id": brokerage_id,
            "timestamp": datetime.now().isoformat(),
            "holdings": [
                {"symbol": "AAPL", "quantity": 100, "price": 150.0},
                {"symbol": "GOOGL", "quantity": 50, "price": 2800.0},
            ],
        }
        # In a real scenario, you might push this to XCom or write to a file
        return json.dumps(holdings)

    def analyze_portfolio(holdings_data: str):
        """
        Analyze portfolio holdings.
        In a real scenario, this would compute metrics like allocation, risk, etc.
        """
        holdings = json.loads(holdings_data)
        analysis = {
            "brokerage_id": holdings["brokerage_id"],
            "total_value": sum(
                h["quantity"] * h["price"] for h in holdings["holdings"]
            ),
            "holdings_count": len(holdings["holdings"]),
            "analysis_timestamp": datetime.now().isoformat(),
        }
        return json.dumps(analysis)

    def aggregate_and_rebalance(*portfolio_analyses):
        """
        Aggregate all portfolio analyses and compute rebalancing trades.
        """
        analyses = [json.loads(pa) for pa in portfolio_analyses]
        total_value = sum(a["total_value"] for a in analyses)
        rebalancing_plan = {
            "total_portfolio_value": total_value,
            "brokerages": [a["brokerage_id"] for a in analyses],
            "rebalancing_timestamp": datetime.now().isoformat(),
            "trades": [
                {
                    "brokerage_id": a["brokerage_id"],
                    "action": "BUY",
                    "symbol": "VTI",
                    "quantity": 10,
                }
                for a in analyses
            ],
        }
        return json.dumps(rebalancing_plan)

    def generate_trade_orders(rebalancing_plan: str):
        """
        Generate trade orders CSV file from the rebalancing plan.
        """
        plan = json.loads(rebalancing_plan)
        date_str = datetime.now().strftime("%Y-%m-%d")
        file_path = Path(f"/tmp/trade_orders_{date_str}.csv")
        with open(file_path, "w") as f:
            f.write("brokerage_id,action,symbol,quantity\n")
            for trade in plan["trades"]:
                f.write(
                    f"{trade['brokerage_id']},{trade['action']},{trade['symbol']},{trade['quantity']}\n"
                )
        return str(file_path)

    # Create fetch tasks
    fetch_tasks = []
    for i in range(1, 6):
        task_id = f"fetch_brokerage_holdings_{i}"
        brokerage_id = f"BROKERAGE_00{i}"
        fetch_task = PythonOperator(
            task_id=task_id,
            python_callable=fetch_brokerage_holdings,
            op_kwargs={"brokerage_id": brokerage_id},
            retries=2,
            retry_delay=timedelta(minutes=5),
        )
        fetch_tasks.append(fetch_task)

    # Create analysis tasks
    analysis_tasks = []
    for i in range(1, 6):
        task_id = f"analyze_portfolio_{i}"
        analysis_task = PythonOperator(
            task_id=task_id,
            python_callable=analyze_portfolio,
            op_args=[f"{{{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_{i}') }}}}"],
        )
        analysis_tasks.append(analysis_task)

    # Set dependencies: fetch -> analyze
    for fetch_task, analysis_task in zip(fetch_tasks, analysis_tasks):
        fetch_task >> analysis_task

    # Aggregate and rebalance task
    aggregate_task = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_rebalance,
        op_args=[
            f"{{{{ ti.xcom_pull(task_ids='analyze_portfolio_{i}') }}}}"
            for i in range(1, 6)
        ],
    )

    # Generate trade orders task
    generate_orders_task = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders,
        op_args=["{{ ti.xcom_pull(task_ids='aggregate_and_rebalance') }}"],
    )

    # Set dependencies: all analyses -> aggregate -> generate
    for analysis_task in analysis_tasks:
        analysis_task >> aggregate_task

    aggregate_task >> generate_orders_task