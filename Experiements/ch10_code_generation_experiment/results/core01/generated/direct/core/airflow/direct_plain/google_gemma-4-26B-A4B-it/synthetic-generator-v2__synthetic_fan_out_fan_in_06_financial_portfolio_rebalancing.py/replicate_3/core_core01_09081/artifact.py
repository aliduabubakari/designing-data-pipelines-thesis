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

def fetch_holdings(brokerage_id, **kwargs):
    """
    Simulates fetching holdings from a brokerage API.
    """
    print(f"Fetching holdings for brokerage account: {brokerage_id}")
    # In a real scenario, this would use an HTTP connection/request
    # to the brokerage API and return data.
    return {"brokerage_id": brokerage_id, "holdings": []}

def analyze_portfolio(holdings_data, **kwargs):
    """
    Simulates analyzing a single portfolio.
    """
    print(f"Analyzing portfolio for: {holdings_data.get('brokerage_id')}")
    return {"analysis_result": "optimized_weights"}

def aggregate_rebalance(ti, **kwargs):
    """
    Aggregates all portfolio analyses and computes rebalancing trades.
    """
    # Pulling results from all 5 analysis tasks using XCom
    analyses = []
    for i in range(1, 6):
        analysis = ti.xcom_pull(task_ids=f'analyze_portfolio_{i}')
        analyses.append(analysis)
    
    print(f"Aggregating {len(analyses)} portfolio analyses.")
    return {"rebalancing_plan": "buy_sell_list"}

def generate_orders(ti, **kwargs):
    """
    Generates trade orders from the rebalancing plan and saves to CSV.
    """
    plan = ti.xcom_pull(task_ids='aggregate_and_rebalance')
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
    brokerage_ids = ['BROKERAGE_001', 'BROKERAGE_002', 'BROKERAGE_003', 'BROKERAGE_004', 'BROKERAGE_005']

    # Lists to keep track of tasks for dependency mapping
    fetch_tasks = []
    analyze_tasks = []

    # Create the Fan-Out pattern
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
            # The input is passed via XCom from the fetch task
            op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_" + str(i) + "') }}"},
        )

        fetch_task >> analyze_task
        
        fetch_tasks.append(fetch_task)
        analyze_tasks.append(analyze_task)

    # Fan-In: Aggregate all analysis results
    aggregate_task = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_rebalance,
    )

    # Final step: Generate trade orders
    generate_orders_task = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_orders,
    )

    # Set dependencies for Fan-In and final step
    analyze_tasks >> aggregate_task >> generate_orders_task