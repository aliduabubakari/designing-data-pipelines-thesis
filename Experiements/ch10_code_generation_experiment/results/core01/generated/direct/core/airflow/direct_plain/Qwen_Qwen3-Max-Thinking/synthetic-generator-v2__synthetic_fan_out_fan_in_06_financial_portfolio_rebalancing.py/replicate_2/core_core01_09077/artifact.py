from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def fetch_brokerage_holdings(brokerage_id: str, **context):
    # Simulated function to fetch holdings from brokerage API
    # In real implementation, this would call the brokerage API
    # and return or store holdings data (e.g., in XCom or a file)
    print(f"Fetching holdings for {brokerage_id}")
    # Example: return some dummy data
    return {"account": brokerage_id, "holdings": []}


def analyze_portfolio(holdings_data, **context):
    # Simulated portfolio analysis
    print(f"Analyzing portfolio for {holdings_data['account']}")
    return {"account": holdings_data["account"], "analysis": "balanced"}


def aggregate_and_rebalance(**context):
    # Pull all portfolio analyses from XCom
    analyses = [
        context["ti"].xcom_pull(task_ids=f"analyze_portfolio_{i}")
        for i in range(1, 6)
    ]
    print("Aggregating analyses:", analyses)
    return {"rebalancing_plan": "execute_trades"}


def generate_trade_orders(rebalancing_plan, **context):
    # Generate trade orders file
    from datetime import date
    filename = f"trade_orders_{date.today()}.csv"
    print(f"Generating trade orders to {filename}")
    # In real use, write to file system or object store
    return filename


# Default arguments with retry policy as observed
default_args = {
    "owner": "finance_team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="financial_portfolio_rebalancing",
    default_args=default_args,
    schedule_interval=None,  # Schedule unknown
    catchup=False,  # Assumed safe default
    tags=["finance", "portfolio", "rebalancing"],
) as dag:

    # Fetch holdings tasks
    fetch_tasks = []
    for i in range(1, 6):
        task = PythonOperator(
            task_id=f"fetch_brokerage_holdings_{i}",
            python_callable=fetch_brokerage_holdings,
            op_kwargs={"brokerage_id": f"BROKERAGE_00{i}"},
        )
        fetch_tasks.append(task)

    # Analyze portfolio tasks
    analyze_tasks = []
    for i in range(1, 6):
        task = PythonOperator(
            task_id=f"analyze_portfolio_{i}",
            python_callable=analyze_portfolio,
            op_args=[],
        )
        analyze_tasks.append(task)

    # Set dependencies: fetch -> analyze
    for fetch, analyze in zip(fetch_tasks, analyze_tasks):
        fetch >> analyze

    # Aggregate and rebalance
    aggregate_task = PythonOperator(
        task_id="aggregate_and_rebalance",
        python_callable=aggregate_and_rebalance,
    )

    # All analyze tasks must complete before aggregation
    for analyze in analyze_tasks:
        analyze >> aggregate_task

    # Generate trade orders
    generate_task = PythonOperator(
        task_id="generate_trade_orders",
        python_callable=generate_trade_orders,
        op_args=[],
    )

    aggregate_task >> generate_task