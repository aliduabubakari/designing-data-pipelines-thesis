from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def fetch_holdings(brokerage_id, **kwargs):
    """Retrieve holdings from a specific brokerage account via API."""
    print(f"Fetching holdings for {brokerage_id}")
    return {"brokerage_id": brokerage_id, "holdings": []}


def analyze_portfolio(holdings_data, **kwargs):
    """Analyze the holdings from a specific account."""
    print(f"Analyzing portfolio for {holdings_data['brokerage_id']}")
    return {"brokerage_id": holdings_data['brokerage_id'], "analysis": "balanced"}


def aggregate_and_rebalance(**kwargs):
    """Aggregate all portfolio analyses and compute rebalancing trades."""
    print("Aggregating portfolio analyses and computing rebalancing trades")
    return {"rebalancing_plan": "trade_plan_v1"}


def generate_trade_orders(rebalancing_plan, **kwargs):
    """Generate trade orders from the rebalancing plan."""
    ds = kwargs.get('ds', datetime.now().strftime('%Y-%m-%d'))
    filename = f"trade_orders_{ds}.csv"
    print(f"Generating trade orders to {filename}")
    return filename


default_args = {
    'owner': 'data_engineering',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing',
    default_args=default_args,
    description='Financial Portfolio Rebalancing',
    schedule_interval=None,
    catchup=False,
    tags=['finance', 'rebalancing']
) as dag:

    fetch_1 = PythonOperator(
        task_id='fetch_brokerage_holdings_1',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_001'},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    fetch_2 = PythonOperator(
        task_id='fetch_brokerage_holdings_2',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_002'},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    fetch_3 = PythonOperator(
        task_id='fetch_brokerage_holdings_3',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_003'},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    fetch_4 = PythonOperator(
        task_id='fetch_brokerage_holdings_4',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_004'},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    fetch_5 = PythonOperator(
        task_id='fetch_brokerage_holdings_5',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_005'},
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    analyze_1 = PythonOperator(
        task_id='analyze_portfolio_1',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': {'brokerage_id': 'BROKERAGE_001', 'holdings': []}},
    )

    analyze_2 = PythonOperator(
        task_id='analyze_portfolio_2',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': {'brokerage_id': 'BROKERAGE_002', 'holdings': []}},
    )

    analyze_3 = PythonOperator(
        task_id='analyze_portfolio_3',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': {'brokerage_id': 'BROKERAGE_003', 'holdings': []}},
    )

    analyze_4 = PythonOperator(
        task_id='analyze_portfolio_4',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': {'brokerage_id': 'BROKERAGE_004', 'holdings': []}},
    )

    analyze_5 = PythonOperator(
        task_id='analyze_portfolio_5',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': {'brokerage_id': 'BROKERAGE_005', 'holdings': []}},
    )

    aggregate = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance,
    )

    generate = PythonOperator(
        task_id='generate_trade_orders',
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