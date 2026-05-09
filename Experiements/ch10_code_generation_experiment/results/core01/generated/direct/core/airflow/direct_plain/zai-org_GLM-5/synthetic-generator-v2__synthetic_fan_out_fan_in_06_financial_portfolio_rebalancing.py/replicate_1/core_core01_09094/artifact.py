"""
Financial Portfolio Rebalancing DAG

Fetches holdings from five brokerage accounts, analyzes each portfolio independently,
aggregates results into a rebalancing plan, and generates trade orders.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Brokerage account configurations
BROKERAGE_ACCOUNTS = [
    {'id': 'BROKERAGE_001', 'index': 1},
    {'id': 'BROKERAGE_002', 'index': 2},
    {'id': 'BROKERAGE_003', 'index': 3},
    {'id': 'BROKERAGE_004', 'index': 4},
    {'id': 'BROKERAGE_005', 'index': 5},
]


def fetch_brokerage_holdings(brokerage_id: str, **context):
    """
    Retrieve holdings from a brokerage account via API.
    
    Args:
        brokerage_id: The brokerage account identifier
        **context: Airflow context
    
    Returns:
        Holdings data dictionary
    """
    # Placeholder for actual brokerage API integration
    # In production, this would make HTTP requests to the brokerage API
    holdings_data = {
        'brokerage_id': brokerage_id,
        'holdings': [
            {'symbol': 'AAPL', 'quantity': 100, 'value': 15000.00},
            {'symbol': 'GOOGL', 'quantity': 50, 'value': 7500.00},
            {'symbol': 'MSFT', 'quantity': 75, 'value': 22500.00},
        ],
        'total_value': 45000.00,
        'currency': 'USD',
        'fetched_at': datetime.now().isoformat(),
    }
    
    # Push holdings data to XCom for downstream tasks
    context['ti'].xcom_push(key='holdings_data', value=holdings_data)
    return holdings_data


def analyze_portfolio(account_index: int, **context):
    """
    Analyze portfolio holdings for a specific account.
    
    Args:
        account_index: The account index (1-5)
        **context: Airflow context
    
    Returns:
        Portfolio analysis dictionary
    """
    # Pull holdings data from the corresponding fetch task
    task_instance = context['ti']
    holdings_data = task_instance.xcom_pull(
        key='holdings_data',
        task_ids=f'fetch_brokerage_holdings_{account_index}'
    )
    
    if holdings_data is None:
        raise ValueError(f"No holdings data found for account {account_index}")
    
    # Placeholder for actual portfolio analysis logic
    # In production, this would perform risk analysis, allocation checks, etc.
    portfolio_analysis = {
        'account_index': account_index,
        'brokerage_id': holdings_data.get('brokerage_id'),
        'current_allocation': {
            'equities': 0.70,
            'bonds': 0.20,
            'cash': 0.10,
        },
        'target_allocation': {
            'equities': 0.60,
            'bonds': 0.30,
            'cash': 0.10,
        },
        'drift_score': 0.15,
        'rebalancing_needed': True,
        'analyzed_at': datetime.now().isoformat(),
    }
    
    # Push analysis to XCom
    task_instance.xcom_push(key='portfolio_analysis', value=portfolio_analysis)
    return portfolio_analysis


def aggregate_and_rebalance(**context):
    """
    Aggregate all portfolio analyses and compute rebalancing trades.
    
    Args:
        **context: Airflow context
    
    Returns:
        Rebalancing plan dictionary
    """
    task_instance = context['ti']
    
    # Pull all portfolio analyses from upstream tasks
    analyses = []
    for i in range(1, 6):
        analysis = task_instance.xcom_pull(
            key='portfolio_analysis',
            task_ids=f'analyze_portfolio_{i}'
        )
        if analysis:
            analyses.append(analysis)
    
    if not analyses:
        raise ValueError("No portfolio analyses found")
    
    # Placeholder for actual rebalancing optimization logic
    # In production, this would compute optimal trades across all accounts
    rebalancing_plan = {
        'total_accounts': len(analyses),
        'accounts_needing_rebalance': sum(1 for a in analyses if a.get('rebalancing_needed', False)),
        'trades': [
            {
                'account': 'BROKERAGE_001',
                'action': 'SELL',
                'symbol': 'AAPL',
                'quantity': 20,
            },
            {
                'account': 'BROKERAGE_002',
                'action': 'BUY',
                'symbol': 'BND',
                'quantity': 30,
            },
        ],
        'estimated_cost': 0.00,
        'execution_priority': 'HIGH',
        'created_at': datetime.now().isoformat(),
    }
    
    # Push rebalancing plan to XCom
    task_instance.xcom_push(key='rebalancing_plan', value=rebalancing_plan)
    return rebalancing_plan


def generate_trade_orders(**context):
    """
    Generate trade orders from the rebalancing plan.
    
    Args:
        **context: Airflow context
    
    Returns:
        Path to the generated trade orders file
    """
    task_instance = context['ti']
    rebalancing_plan = task_instance.xcom_pull(
        key='rebalancing_plan',
        task_ids='aggregate_and_rebalance'
    )
    
    if rebalancing_plan is None:
        raise ValueError("No rebalancing plan found")
    
    # Generate filename with execution date
    execution_date = context['execution_date']
    date_str = execution_date.strftime('%Y%m%d')
    filename = f'trade_orders_{date_str}.csv'
    
    # Placeholder for actual file generation
    # In production, this would write to a filesystem or cloud storage
    trades = rebalancing_plan.get('trades', [])
    
    # Simulate CSV content generation
    csv_content = 'account,action,symbol,quantity\n'
    for trade in trades:
        csv_content += f"{trade['account']},{trade['action']},{trade['symbol']},{trade['quantity']}\n"
    
    # Log the generated content (in production, write to filesystem)
    print(f"Generated trade orders file: {filename}")
    print(f"Total trades: {len(trades)}")
    print(f"CSV Content:\n{csv_content}")
    
    # Push filename to XCom
    task_instance.xcom_push(key='trade_orders_file', value=filename)
    return filename


# DAG definition
with DAG(
    dag_id='financial_portfolio_rebalancing',
    default_args=default_args,
    description='Fetch holdings from five brokerage accounts, analyze each portfolio, '
                'aggregate results, and generate trade orders',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['finance', 'portfolio', 'rebalancing', 'batch'],
    doc_md="""
    ## Financial Portfolio Rebalancing Pipeline
    
    This DAG implements a fan-out/fan-in pattern for portfolio rebalancing:
    
    1. **Fan-out**: Fetch holdings from 5 brokerage accounts in parallel
    2. **Parallel Analysis**: Analyze each portfolio independently
    3. **Fan-in**: Aggregate all analyses and compute rebalancing plan
    4. **Output**: Generate trade orders file
    
    ### Data Flow
    - Holdings data flows from fetch tasks to analyze tasks via XCom
    - Portfolio analyses flow to aggregate task via XCom
    - Rebalancing plan flows to generate_trade_orders via XCom
    """,
) as dag:
    
    # Create fetch and analyze tasks for each brokerage account
    fetch_tasks = []
    analyze_tasks = []
    
    for account in BROKERAGE_ACCOUNTS:
        account_index = account['index']
        brokerage_id = account['id']
        
        # Fetch task
        fetch_task = PythonOperator(
            task_id=f'fetch_brokerage_holdings_{account_index}',
            python_callable=fetch_brokerage_holdings,
            op_kwargs={'brokerage_id': brokerage_id},
        )
        fetch_tasks.append(fetch_task)
        
        # Analyze task
        analyze_task = PythonOperator(
            task_id=f'analyze_portfolio_{account_index}',
            python_callable=analyze_portfolio,
            op_kwargs={'account_index': account_index},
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
    
    # Define task dependencies
    # Fan-out: Each fetch task feeds into its corresponding analyze task
    for i in range(len(BROKERAGE_ACCOUNTS)):
        fetch_tasks[i] >> analyze_tasks[i]
    
    # Fan-in: All analyze tasks feed into aggregate task
    analyze_tasks >> aggregate_task >> generate_task