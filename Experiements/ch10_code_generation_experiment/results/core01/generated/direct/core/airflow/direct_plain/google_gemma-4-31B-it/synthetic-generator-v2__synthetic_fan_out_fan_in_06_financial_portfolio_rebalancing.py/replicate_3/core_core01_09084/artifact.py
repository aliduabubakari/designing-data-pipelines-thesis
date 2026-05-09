from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# --- Task Implementations ---

def fetch_brokerage_holdings(brokerage_id, **kwargs):
    """
    Mechanism: http_request (simulated via python_callable)
    Objective: Retrieve holdings from a specific brokerage account.
    """
    print(f"Fetching holdings for brokerage account: {brokerage_id}")
    # Simulate API call to brokerage API
    holdings_data = {"brokerage_id": brokerage_id, "assets": ["AAPL", "MSFT", "GOOGL"], "value": 10000}
    return holdings_data

def analyze_portfolio(brokerage_index, **kwargs):
    """
    Objective: Analyze the holdings from a specific account.
    """
    ti = kwargs['ti']
    # Pull data from the corresponding fetch task
    holdings = ti.xcom_pull(task_ids=f'fetch_brokerage_holdings_{brokerage_index}')
    print(f"Analyzing portfolio for account {brokerage_index} with data: {holdings}")
    
    # Simulate analysis logic
    analysis = {"brokerage_index": brokerage_index, "status": "underweight", "suggested_adjustment": 500}
    return analysis

def aggregate_and_rebalance(**kwargs):
    """
    Objective: Aggregate all portfolio analyses and compute rebalancing trades.
    """
    ti = kwargs['ti']
    # Pull analysis from all 5 parallel branches
    analyses = []
    for i in range(1, 6):
        analysis = ti.xcom_pull(task_ids=f'analyze_portfolio_{i}')
        analyses.append(analysis)
    
    print(f"Aggregating analyses: {analyses}")
    # Simulate rebalancing plan calculation
    rebalancing_plan = {"total_adjustment": sum(a['suggested_adjustment'] for a in analyses), "strategy": "mean_variance"}
    return rebalancing_plan

def generate_trade_orders(**kwargs):
    """
    Objective: Generate trade orders from the rebalancing plan.
    Mechanism: shell_command/filesystem (simulated via python_callable)
    """
    ti = kwargs['ti']
    plan = ti.xcom_pull(task_ids='aggregate_and_rebalance')
    execution_date = kwargs['ds']
    filename = f"trade_orders_{execution_date}.csv"
    
    print(f"Generating trade orders based on plan: {plan}")
    print(f"Writing orders to file: {filename}")
    # Simulate writing to CSV
    with open(f"/tmp/{filename}", "w") as f:
        f.write(f"OrderDate,PlanValue\n{execution_date},{plan['total_adjustment']}")
    
    return filename

# --- DAG Definition ---

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing',
    name='Financial Portfolio Rebalancing',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=['finance', 'fan_out_fan_in'],
) as dag:

    # We use a loop to create the fan-out structure for 5 brokerage accounts
    analysis_tasks = []
    
    for i in range(1, 6):
        brokerage_id = f"BROKERAGE_00{i}"
        
        # Fetch Task: Specific retry policy as per requirements
        fetch_task = PythonOperator(
            task_id=f'fetch_brokerage_holdings_{i}',
            python_callable=fetch_brokerage_holdings,
            op_kwargs={'brokerage_id': brokerage_id},
            retries=2,
            retry_delay=timedelta(minutes=5),
        )
        
        # Analyze Task
        analyze_task = PythonOperator(
            task_id=f'analyze_portfolio_{i}',
            python_callable=analyze_portfolio,
            op_kwargs={'brokerage_index': i},
        )
        
        # Dependency: Fetch -> Analyze
        fetch_task >> analyze_task
        analysis_tasks.append(analyze_task)

    # Aggregate Task (Fan-in point)
    aggregate_task = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance,
    )

    # Final Order Generation Task
    generate_orders_task = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_trade_orders,
    )

    # Set dependencies for fan-in and final step
    analysis_tasks >> aggregate_task >> generate_orders_task