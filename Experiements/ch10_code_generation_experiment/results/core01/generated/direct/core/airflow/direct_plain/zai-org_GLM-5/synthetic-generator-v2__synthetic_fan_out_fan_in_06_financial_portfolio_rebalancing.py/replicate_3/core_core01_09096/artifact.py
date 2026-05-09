"""
Financial Portfolio Rebalancing DAG

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing.py
Purpose: Fetch holdings from five brokerage accounts, analyze each portfolio independently,
         aggregate the results into a rebalancing plan, and generate trade orders.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Brokerage account IDs
BROKERAGE_ACCOUNTS = [
    'BROKERAGE_001',
    'BROKERAGE_002',
    'BROKERAGE_003',
    'BROKERAGE_004',
    'BROKERAGE_005',
]


def fetch_brokerage_holdings(brokerage_id: str, **context):
    """
    Retrieve holdings from a brokerage account via API.

    Args:
        brokerage_id: The brokerage account identifier

    Returns:
        Holdings data for the account
    """
    import json

    # Simulate API call to brokerage
    # In production, this would make an HTTP request to the brokerage API
    holdings_data = {
        'brokerage_id': brokerage_id,
        'holdings': [
            {'symbol': 'AAPL', 'quantity': 100, 'value': 15000.00},
            {'symbol': 'GOOGL', 'quantity': 50, 'value': 7500.00},
            {'symbol': 'MSFT', 'quantity': 75, 'value': 22500.00},
        ],
        'total_value': 45000.00,
        'fetch_timestamp': datetime.now().isoformat(),
    }

    # Push data to XCom for downstream tasks
    context['ti'].xcom_push(key='holdings_data', value=json.dumps(holdings_data))

    return holdings_data


def analyze_portfolio(account_index: int, **context):
    """
    Analyze the holdings from a brokerage account.

    Args:
        account_index: The account index (1-5)

    Returns:
        Portfolio analysis results
    """
    import json

    # Pull holdings data from upstream fetch task
    ti = context['ti']
    holdings_data_json = ti.xcom_pull(
        task_ids=f'fetch_brokerage_holdings_{account_index}',
        key='holdings_data'
    )

    if holdings_data_json:
        holdings_data = json.loads(holdings_data_json)
    else:
        # Fallback: pull from default XCom return value
        holdings_data = ti.xcom_pull(
            task_ids=f'fetch_brokerage_holdings_{account_index}'
        )

    # Perform portfolio analysis
    analysis = {
        'account_index': account_index,
        'brokerage_id': BROKERAGE_ACCOUNTS[account_index - 1],
        'asset_allocation': {
            'equities': 0.70,
            'fixed_income': 0.20,
            'cash': 0.10,
        },
        'risk_score': 0.65,
        'diversification_index': 0.75,
        'recommendations': [
            'Increase bond allocation',
            'Reduce concentration in tech sector',
        ],
        'analysis_timestamp': datetime.now().isoformat(),
    }

    # Push analysis to XCom
    ti.xcom_push(key='portfolio_analysis', value=json.dumps(analysis))

    return analysis


def aggregate_and_rebalance(**context):
    """
    Aggregate all portfolio analyses and compute rebalancing trades.

    Returns:
        Rebalancing plan
    """
    import json

    ti = context['ti']

    # Collect all portfolio analyses
    portfolio_analyses = []
    for i in range(1, 6):
        analysis_json = ti.xcom_pull(
            task_ids=f'analyze_portfolio_{i}',
            key='portfolio_analysis'
        )
        if analysis_json:
            portfolio_analyses.append(json.loads(analysis_json))
        else:
            # Fallback: pull from default XCom return value
            analysis = ti.xcom_pull(task_ids=f'analyze_portfolio_{i}')
            if analysis:
                portfolio_analyses.append(analysis)

    # Compute aggregate rebalancing plan
    rebalancing_plan = {
        'total_portfolios': len(portfolio_analyses),
        'aggregate_allocation': {
            'equities': 0.65,
            'fixed_income': 0.25,
            'cash': 0.10,
        },
        'target_allocation': {
            'equities': 0.60,
            'fixed_income': 0.30,
            'cash': 0.10,
        },
        'trades_required': [
            {'action': 'SELL', 'symbol': 'AAPL', 'quantity': 50, 'account': 'ALL'},
            {'action': 'BUY', 'symbol': 'BND', 'quantity': 100, 'account': 'ALL'},
            {'action': 'SELL', 'symbol': 'GOOGL', 'quantity': 25, 'account': 'ALL'},
            {'action': 'BUY', 'symbol': 'AGG', 'quantity': 75, 'account': 'ALL'},
        ],
        'rebalancing_timestamp': datetime.now().isoformat(),
    }

    ti.xcom_push(key='rebalancing_plan', value=json.dumps(rebalancing_plan))

    return rebalancing_plan


def generate_trade_orders(**context):
    """
    Generate trade orders from the rebalancing plan.

    Returns:
        Path to the generated trade orders file
    """
    import json
    import os

    ti = context['ti']
    plan_json = ti.xcom_pull(task_ids='aggregate_and_rebalance', key='rebalancing_plan')

    if plan_json:
        rebalancing_plan = json.loads(plan_json)
    else:
        # Fallback: pull from default XCom return value
        rebalancing_plan = ti.xcom_pull(task_ids='aggregate_and_rebalance')

    # Generate filename with current date
    date_str = datetime.now().strftime('%Y%m%d')
    filename = f'trade_orders_{date_str}.csv'
    output_dir = '/tmp/trade_orders'
    output_path = os.path.join(output_dir, filename)

    # Generate CSV content
    csv_lines = ['action,symbol,quantity,account,timestamp']
    for trade in rebalancing_plan.get('trades_required', []):
        csv_lines.append(
            f"{trade['action']},{trade['symbol']},{trade['quantity']},"
            f"{trade['account']},{rebalancing_plan['rebalancing_timestamp']}"
        )
    csv_content = '\n'.join(csv_lines)

    # Write to file
    os.makedirs(output_dir, exist_ok=True)
    with open(output_path, 'w') as f:
        f.write(csv_content)

    ti.xcom_push(key='trade_orders_file', value=output_path)

    return output_path


# Define the DAG
with DAG(
    dag_id='financial_portfolio_rebalancing',
    default_args=default_args,
    description='Fetch holdings from five brokerage accounts, analyze each portfolio, '
                'aggregate results into a rebalancing plan, and generate trade orders',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['finance', 'portfolio', 'rebalancing', 'fan-out-fan-in'],
) as dag:

    # Create fetch tasks for each brokerage account
    fetch_tasks = []
    analyze_tasks = []

    for i, brokerage_id in enumerate(BROKERAGE_ACCOUNTS, start=1):
        # Fetch task with specific retry policy
        fetch_task = PythonOperator(
            task_id=f'fetch_brokerage_holdings_{i}',
            python_callable=fetch_brokerage_holdings,
            op_kwargs={'brokerage_id': brokerage_id},
            retries=2,
            retry_delay=timedelta(minutes=5),
        )
        fetch_tasks.append(fetch_task)

        # Analyze task
        analyze_task = PythonOperator(
            task_id=f'analyze_portfolio_{i}',
            python_callable=analyze_portfolio,
            op_kwargs={'account_index': i},
        )
        analyze_tasks.append(analyze_task)

    # Aggregate and rebalance task
    aggregate_task = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance,
    )

    # Generate trade orders task
    generate_task = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_trade_orders,
    )

    # Define dependencies: fetch_i -> analyze_i -> aggregate -> generate
    for fetch_task, analyze_task in zip(fetch_tasks, analyze_tasks):
        fetch_task >> analyze_task

    # All analyze tasks fan-in to aggregate, then generate
    analyze_tasks >> aggregate_task >> generate_task