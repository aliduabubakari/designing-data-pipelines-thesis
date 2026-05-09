from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'finance_team',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
}

# Mock functions to simulate the business logic
def fetch_holdings(brokerage_id, **kwargs):
    """Simulates fetching holdings from a brokerage API."""
    print(f"Fetching holdings for brokerage account: {brokerage_id}")
    # In a real scenario, this would use an HTTP connection to the brokerage API
    return {"brokerage_id": brokerage_id, "holdings": []}

def analyze_portfolio(account_index, **kwargs):
    """Simulates analyzing a specific portfolio."""
    # Pulling data from XCom (simulated)
    holdings = kwargs['ti'].xcom_pull(task_ids=f'fetch_brokerage_holdings_{account_index}')
    print(f"Analyzing portfolio for account {account_index} with data: {holdings}")
    return {"account_index": account_index, "analysis": "optimized"}

def aggregate_rebalance(**kwargs):
    """Aggregates all analyses and computes the rebalancing plan."""
    analyses = []
    for i in range(1, 6):
        analysis = kwargs['ti'].xcom_pull(task_ids=f'analyze_portfolio_{i}')
        analyses.append(analysis)
    print(f"Aggregating analyses: {analyses}")
    return {"rebalancing_plan": "BUY AAPL, SELL TSLA"}

def generate_orders(**kwargs):
    """Generates trade orders and saves to a CSV file."""
    plan = kwargs['ti'].xcom_pull(task_ids='aggregate_and_rebalance')
    execution_date = kwargs['ds']
    filename = f"trade_orders_{execution_date}.csv"
    print(f"Generating trade orders from plan: {plan}")
    print(f"Saving orders to {filename}")
    return filename

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing',
    default_args=default_args,
    description='Fetch holdings from five brokerage accounts, analyze each portfolio independently, aggregate the results into a rebalancing plan, and generate trade orders.',
    schedule_interval=None,
    catchup=False,
    tags=['finance', 'portfolio_rebalancing'],
) as dag:

    # Define the brokerage IDs
    brokerage_ids = [
        'BROKERAGE_001',
        'BROKERAGE_002',
        'BROKERAGE_003',
        'BROKERAGE_004',
        'BROKERAGE_005'
    ]

    # Lists to hold task objects for dependency mapping
    fetch_tasks = []
    analyze_tasks = []

    # Create Fan-Out tasks (Fetch and Analyze)
    for i, b_id in enumerate(brokerage_ids, start=1):
        
        fetch_task = PythonOperator(
            task_id=f'fetch_brokerage_holdings_{i}',
            python_callable=fetch_holdings,
            op_kwargs={'brokerage_id': b_id},
            retries=2,
            retry_delay=timedelta(minutes=5),
        )
        
        analyze_task = PythonOperator(
            task_id=f'analyze_portfolio_{i}',
            python_callable=analyze_portfolio,
            op_kwargs={'account_index': i},
        )
        
        # Set dependency within the fan-out branch
        fetch_task >> analyze_task
        
        fetch_tasks.append(fetch_task)
        analyze_tasks.append(analyze_task)

    # Fan-In task: Aggregate and Rebalance
    aggregate_task = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_rebalance,
    )

    # Final task: Generate Trade Orders
    generate_orders_task = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_orders,
    )

    # Set dependencies for Fan-In and final step
    # All analyze tasks must complete before aggregation
    analyze_tasks >> aggregate_task >> generate_orders_task