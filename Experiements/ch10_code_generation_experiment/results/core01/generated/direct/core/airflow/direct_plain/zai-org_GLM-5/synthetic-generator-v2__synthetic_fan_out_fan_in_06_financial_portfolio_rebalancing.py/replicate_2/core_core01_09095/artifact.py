"""
Financial Portfolio Rebalancing DAG

Fetch holdings from five brokerage accounts, analyze each portfolio independently,
aggregate the results into a rebalancing plan, and generate trade orders.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging


def fetch_brokerage_holdings(brokerage_id: str, **context):
    """
    Retrieve holdings from a brokerage account via API.
    
    Args:
        brokerage_id: The brokerage account identifier
    Returns:
        Holdings data dictionary
    """
    logging.info(f"Fetching holdings from brokerage account {brokerage_id}")
    
    # Simulate HTTP request to brokerage API
    # In production: response = requests.get(f"https://api.brokerage.com/holdings/{brokerage_id}")
    
    holdings_data = {
        'brokerage_id': brokerage_id,
        'holdings': [
            {'symbol': 'AAPL', 'quantity': 100, 'value': 15000},
            {'symbol': 'GOOGL', 'quantity': 50, 'value': 7500},
            {'symbol': 'MSFT', 'quantity': 75, 'value': 22500},
        ],
        'total_value': 45000,
        'fetch_timestamp': datetime.utcnow().isoformat(),
    }
    
    context['ti'].xcom_push(key='holdings_data', value=holdings_data)
    logging.info(f"Successfully fetched holdings for {brokerage_id}")
    return holdings_data


def analyze_portfolio(portfolio_index: int, **context):
    """
    Analyze holdings from a specific brokerage account.
    
    Args:
        portfolio_index: The portfolio index (1-5)
    Returns:
        Portfolio analysis dictionary
    """
    logging.info(f"Analyzing portfolio {portfolio_index}")
    
    # Pull holdings data from upstream fetch task
    holdings_data = context['ti'].xcom_pull(
        task_ids=f'fetch_brokerage_holdings_{portfolio_index}',
        key='holdings_data'
    )
    
    if not holdings_data:
        raise ValueError(f"No holdings data found for portfolio {portfolio_index}")
    
    # Perform portfolio analysis
    analysis = {
        'brokerage_id': holdings_data['brokerage_id'],
        'portfolio_index': portfolio_index,
        'holdings': holdings_data['holdings'],
        'total_value': holdings_data['total_value'],
        'analysis': {
            'diversification_score': 0.75,
            'risk_level': 'moderate',
            'recommended_rebalance': True,
            'asset_allocation': {
                'equities': 0.70,
                'fixed_income': 0.20,
                'cash': 0.10,
            },
        },
        'analysis_timestamp': datetime.utcnow().isoformat(),
    }
    
    context['ti'].xcom_push(key='portfolio_analysis', value=analysis)
    logging.info(f"Completed analysis for portfolio {portfolio_index}")
    return analysis


def aggregate_and_rebalance(**context):
    """
    Aggregate all portfolio analyses and compute rebalancing trades.
    
    Returns:
        Rebalancing plan dictionary
    """
    logging.info("Aggregating portfolio analyses and computing rebalancing plan")
    
    # Pull all portfolio analyses from XCom
    analyses = []
    for i in range(1, 6):
        analysis = context['ti'].xcom_pull(
            task_ids=f'analyze_portfolio_{i}',
            key='portfolio_analysis'
        )
        if analysis:
            analyses.append(analysis)
    
    if len(analyses) != 5:
        raise ValueError(f"Expected 5 portfolio analyses, received {len(analyses)}")
    
    # Calculate aggregate metrics
    total_portfolio_value = sum(a['total_value'] for a in analyses)
    
    # Compute rebalancing plan
    rebalancing_plan = {
        'plan_id': f"rebalance_{context['execution_date'].strftime('%Y%m%d_%H%M%S')}",
        'total_portfolio_value': total_portfolio_value,
        'accounts_analyzed': len(analyses),
        'accounts': analyses,
        'rebalancing_actions': [
            {'action': 'buy', 'symbol': 'BND', 'quantity': 100, 'account': 'BROKERAGE_001', 'reason': 'increase_fixed_income'},
            {'action': 'sell', 'symbol': 'AAPL', 'quantity': 25, 'account': 'BROKERAGE_002', 'reason': 'reduce_concentration'},
            {'action': 'buy', 'symbol': 'VTI', 'quantity': 50, 'account': 'BROKERAGE_003', 'reason': 'diversification'},
            {'action': 'sell', 'symbol': 'GOOGL', 'quantity': 10, 'account': 'BROKERAGE_004', 'reason': 'rebalance_tech'},
            {'action': 'buy', 'symbol': 'VEA', 'quantity': 30, 'account': 'BROKERAGE_005', 'reason': 'international_exposure'},
        ],
        'optimization_strategy': 'target_allocation',
        'target_allocation': {
            'domestic_equities': 0.45,
            'international_equities': 0.25,
            'fixed_income': 0.20,
            'cash': 0.10,
        },
        'created_timestamp': datetime.utcnow().isoformat(),
    }
    
    context['ti'].xcom_push(key='rebalancing_plan', value=rebalancing_plan)
    logging.info(f"Rebalancing plan created with {len(rebalancing_plan['rebalancing_actions'])} actions")
    return rebalancing_plan


def generate_trade_orders(**context):
    """
    Generate trade orders from the rebalancing plan.
    
    Returns:
        Output filename
    """
    logging.info("Generating trade orders from rebalancing plan")
    
    # Pull rebalancing plan from XCom
    rebalancing_plan = context['ti'].xcom_pull(
        task_ids='aggregate_and_rebalance',
        key='rebalancing_plan'
    )
    
    if not rebalancing_plan:
        raise ValueError("No rebalancing plan found")
    
    execution_date = context['execution_date'].strftime('%Y%m%d')
    filename = f'trade_orders_{execution_date}.csv'
    
    # Generate CSV content
    csv_lines = ['action,symbol,quantity,account,reason']
    for action in rebalancing_plan['rebalancing_actions']:
        csv_lines.append(
            f"{action['action']},{action['symbol']},{action['quantity']},{action['account']},{action['reason']}"
        )
    csv_content = '\n'.join(csv_lines)
    
    # In production, write to filesystem or cloud storage
    # with open(f'/data/trade_orders/{filename}', 'w') as f:
    #     f.write(csv_content)
    
    logging.info(f"Trade orders generated: {filename}")
    logging.info(f"Total orders: {len(rebalancing_plan['rebalancing_actions'])}")
    
    context['ti'].xcom_push(key='trade_orders_file', value=filename)
    return filename


# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Fetch-specific arguments with higher retry count
fetch_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='financial_portfolio_rebalancing',
    default_args=default_args,
    description='Fetch holdings from five brokerage accounts, analyze each portfolio, aggregate results, and generate trade orders',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['finance', 'portfolio', 'rebalancing', 'batch'],
    doc_md="""
    ## Financial Portfolio Rebalancing Pipeline
    
    This DAG implements a fan-out/fan-in pattern for portfolio rebalancing:
    
    1. **Fan-out**: Fetch holdings from 5 brokerage accounts in parallel
    2. **Parallel processing**: Analyze each portfolio independently
    3. **Fan-in**: Aggregate analyses and compute rebalancing plan
    4. **Output**: Generate trade orders file
    
    ### Data Flow
    - Holdings data flows from fetch to analyze tasks via XCom
    - Portfolio analyses aggregate at the rebalancing step
    - Final trade orders are written to CSV file
    """,
) as dag:
    
    # Create fetch and analyze tasks for each brokerage account
    fetch_tasks = []
    analyze_tasks = []
    
    brokerage_accounts = [
        ('BROKERAGE_001', 1),
        ('BROKERAGE_002', 2),
        ('BROKERAGE_003', 3),
        ('BROKERAGE_004', 4),
        ('BROKERAGE_005', 5),
    ]
    
    for brokerage_id, index in brokerage_accounts:
        # Fetch task with specific retry configuration
        fetch_task = PythonOperator(
            task_id=f'fetch_brokerage_holdings_{index}',
            python_callable=fetch_brokerage_holdings,
            op_kwargs={'brokerage_id': brokerage_id},
            retries=fetch_args['retries'],
            retry_delay=fetch_args['retry_delay'],
        )
        fetch_tasks.append(fetch_task)
        
        # Analyze task
        analyze_task = PythonOperator(
            task_id=f'analyze_portfolio_{index}',
            python_callable=analyze_portfolio,
            op_kwargs={'portfolio_index': index},
        )
        analyze_tasks.append(analyze_task)
    
    # Aggregate and rebalance task (fan-in point)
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
    for i in range(5):
        fetch_tasks[i] >> analyze_tasks[i]
    
    # Fan-in: All analyze tasks converge to aggregate
    analyze_tasks >> aggregate_task >> generate_task