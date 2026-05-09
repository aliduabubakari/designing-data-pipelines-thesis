from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2023, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="financial_portfolio_rebalancing",
    default_args=default_args,
    description="Financial Portfolio Rebalancing Pipeline",
    schedule_interval=None,
    catchup=False,
    tags=["finance", "rebalancing"],
) as dag:

    def fetch_holdings(brokerage_id, **kwargs):
        """Fetch holdings from a specific brokerage account."""
        print(f"Fetching holdings for brokerage account: {brokerage_id}")
        return {"brokerage_id": brokerage_id, "holdings": []}

    def analyze_portfolio(holdings_data, **kwargs):
        """Analyze holdings data for a specific portfolio."""
        print(f"Analyzing portfolio data: {holdings_data}")
        return {"analysis_status": "complete", "portfolio_data": holdings_data}

    def aggregate_and_rebalance(**kwargs):
        """Aggregate all portfolio analyses and compute rebalancing trades."""
        ti = kwargs["ti"]
        analyses = ti.xcom_pull(
            task_ids=[
                "analyze_portfolio_1",
                "analyze_portfolio_2",
                "analyze_portfolio_3",
                "analyze_portfolio_4",
                "analyze_portfolio_5",
            ]
        )
        print(f"Aggregating {len(analyses)} portfolio analyses for rebalancing.")
        return {"rebalancing_plan": "generated", "inputs": analyses}

    def generate_trade_orders(rebalancing_plan, **kwargs):
        """Generate trade orders from the rebalancing plan."""
        print(f"Generating trade orders from rebalancing plan: {rebalancing_plan}")
        return {"trade_orders_file": "trade_orders_{date}.csv"}

    fetch_1 = PythonOperator(
        task_id="fetch_brokerage_holdings_1",
        python_callable=fetch_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_001"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    fetch_2 = PythonOperator(
        task_id="fetch_brokerage_holdings_2",
        python_callable=fetch_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_002"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    fetch_3 = PythonOperator(
        task_id="fetch_brokerage_holdings_3",
        python_callable=fetch_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_003"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    fetch_4 = PythonOperator(
        task_id="fetch_brokerage_holdings_4",
        python_callable=fetch_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_004"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    fetch_5 = PythonOperator(
        task_id="fetch_brokerage_holdings_5",
        python_callable=fetch_holdings,
        op_kwargs={"brokerage_id": "BROKERAGE_005"},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    analyze_1 = PythonOperator(
        task_id="analyze_portfolio_1",
        python_callable=analyze_portfolio,
    )
    analyze_2 = PythonOperator(
        task_id="analyze_portfolio_2",
        python_callable=analyze_portfolio,
    )
    analyze_3 = PythonOperator(
        task_id="analyze_portfolio_3",
        python_callable=analyze_portfolio,
    )
    analyze_4 = PythonOperator(
        task_id="analyze_portfolio_4",
        python_callable=analyze_portfolio,
    )
    analyze_5 = PythonOperator(
        task_id="analyze_portfolio_5",
        python_callable=analyze_portfolio,
    )

    aggregate = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_rebalance,
    )

    generate_orders = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders,
    )

    fetch_1 >> analyze_1
    fetch_2 >> analyze_2
    fetch_3 >> analyze_3
    fetch_4 >> analyze_4
    fetch_5 >> analyze_5

    analyze_1 >> aggregate
    analyze_2 >> aggregate
    analyze_3 >> aggregate
    analyze_4 >> aggregate
    analyze_5 >> aggregate

    aggregate >> generate_orders