from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def fetch_holdings_1(**kwargs):
    print("Fetching holdings for BROKERAGE_001")
    return {"brokerage_id": "BROKERAGE_001", "holdings": []}


def fetch_holdings_2(**kwargs):
    print("Fetching holdings for BROKERAGE_002")
    return {"brokerage_id": "BROKERAGE_002", "holdings": []}


def fetch_holdings_3(**kwargs):
    print("Fetching holdings for BROKERAGE_003")
    return {"brokerage_id": "BROKERAGE_003", "holdings": []}


def fetch_holdings_4(**kwargs):
    print("Fetching holdings for BROKERAGE_004")
    return {"brokerage_id": "BROKERAGE_004", "holdings": []}


def fetch_holdings_5(**kwargs):
    print("Fetching holdings for BROKERAGE_005")
    return {"brokerage_id": "BROKERAGE_005", "holdings": []}


def analyze_portfolio_1(**kwargs):
    print("Analyzing portfolio 1 holdings")
    return {"analysis": "complete", "portfolio_id": 1}


def analyze_portfolio_2(**kwargs):
    print("Analyzing portfolio 2 holdings")
    return {"analysis": "complete", "portfolio_id": 2}


def analyze_portfolio_3(**kwargs):
    print("Analyzing portfolio 3 holdings")
    return {"analysis": "complete", "portfolio_id": 3}


def analyze_portfolio_4(**kwargs):
    print("Analyzing portfolio 4 holdings")
    return {"analysis": "complete", "portfolio_id": 4}


def analyze_portfolio_5(**kwargs):
    print("Analyzing portfolio 5 holdings")
    return {"analysis": "complete", "portfolio_id": 5}


def aggregate_and_rebalance(**kwargs):
    print("Aggregating all portfolio analyses and computing rebalancing trades")
    return {"rebalancing_plan": "generated"}


def generate_trade_orders(**kwargs):
    print("Generating trade orders from rebalancing plan")
    return "trade_orders.csv"


default_args = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Financial Portfolio Rebalancing Pipeline",
    tags=["finance", "rebalancing"],
) as dag:
    fetch_1 = PythonOperator(
        task_id="fetch_brokerage_holdings_1",
        python_callable=fetch_holdings_1,
    )
    fetch_2 = PythonOperator(
        task_id="fetch_brokerage_holdings_2",
        python_callable=fetch_holdings_2,
    )
    fetch_3 = PythonOperator(
        task_id="fetch_brokerage_holdings_3",
        python_callable=fetch_holdings_3,
    )
    fetch_4 = PythonOperator(
        task_id="fetch_brokerage_holdings_4",
        python_callable=fetch_holdings_4,
    )
    fetch_5 = PythonOperator(
        task_id="fetch_brokerage_holdings_5",
        python_callable=fetch_holdings_5,
    )

    analyze_1 = PythonOperator(
        task_id="analyze_portfolio_1",
        python_callable=analyze_portfolio_1,
    )
    analyze_2 = PythonOperator(
        task_id="analyze_portfolio_2",
        python_callable=analyze_portfolio_2,
    )
    analyze_3 = PythonOperator(
        task_id="analyze_portfolio_3",
        python_callable=analyze_portfolio_3,
    )
    analyze_4 = PythonOperator(
        task_id="analyze_portfolio_4",
        python_callable=analyze_portfolio_4,
    )
    analyze_5 = PythonOperator(
        task_id="analyze_portfolio_5",
        python_callable=analyze_portfolio_5,
    )

    aggregate = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_rebalance,
    )

    generate = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders,
    )

    # Fan-out dependencies
    fetch_1 >> analyze_1
    fetch_2 >> analyze_2
    fetch_3 >> analyze_3
    fetch_4 >> analyze_4
    fetch_5 >> analyze_5

    # Fan-in dependencies
    analyze_1 >> aggregate
    analyze_2 >> aggregate
    analyze_3 >> aggregate
    analyze_4 >> aggregate
    analyze_5 >> aggregate

    # Final step
    aggregate >> generate