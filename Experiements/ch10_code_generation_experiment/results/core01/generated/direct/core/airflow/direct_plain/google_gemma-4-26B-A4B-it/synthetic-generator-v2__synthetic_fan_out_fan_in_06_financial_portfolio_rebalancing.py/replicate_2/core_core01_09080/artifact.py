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
    'retries': 0,
}

# Specific retry policy for fetch tasks
fetch_retry_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def fetch_holdings(brokerage_id, **kwargs):
    """
    Simulates fetching holdings from a brokerage API.
    """
    print(f"Fetching holdings for brokerage account: {brokerage_id}")
    # In a real scenario, this would use the requests library to call the brokerage API
    # and return/push data to XCom.
    return f"holdings_data_for_{brokerage_id}"

def analyze_portfolio(holdings_data, **kwargs):
    """
    Simulates analyzing a single portfolio.
    """
    print(f"Analyzing portfolio with data: {holdings_data}")
    return f"analysis_of_{holdings_data}"

def aggregate_and_rebalance(ti, **kwargs):
    """
    Aggregates all portfolio analyses and computes rebalancing trades.
    """
    # Pulling results from all 5 analysis tasks via XCom
    analyses = ti.xcom_pull(task_ids=[
        'analyze_portfolio_1',
        'analyze_portfolio_2',
        'analyze_portfolio_3',
        'analyze_portfolio_4',
        'analyze_portfolio_5'
    ])
    print(f"Aggregating analyses: {analyses}")
    return "rebalancing_plan_v1"

def generate_trade_orders(ti, **kwargs):
    """
    Generates trade orders from the rebalancing plan and saves to a CSV.
    """
    rebalancing_plan = ti.xcom_pull(task_ids='aggregate_and_rebalance')
    execution_date = kwargs['ds']
    filename = f"trade_orders_{execution_date}.csv"
    print(f"Generating trade orders from {rebalancing_plan} into {filename}")
    # In a real scenario, this would write to the filesystem.
    return filename

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_06_financial_portfolio_rebalancing',
    default_args=default_args,
    description='Fetch holdings from five brokerage accounts, analyze each portfolio independently, aggregate the results into a rebalancing plan, and generate trade orders.',
    schedule_interval=None,
    catchup=False,
    tags=['finance', 'portfolio_management'],
) as dag:

    # --- FAN OUT STAGE: Fetching Holdings ---
    
    fetch_1 = PythonOperator(
        task_id='fetch_brokerage_holdings_1',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_001'},
        **fetch_retry_args
    )

    fetch_2 = PythonOperator(
        task_id='fetch_brokerage_holdings_2',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_002'},
        **fetch_retry_args
    )

    fetch_3 = PythonOperator(
        task_id='fetch_brokerage_holdings_3',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_003'},
        **fetch_retry_args
    )

    fetch_4 = PythonOperator(
        task_id='fetch_brokerage_holdings_4',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_004'},
        **fetch_retry_args
    )

    fetch_5 = PythonOperator(
        task_id='fetch_brokerage_holdings_5',
        python_callable=fetch_holdings,
        op_kwargs={'brokerage_id': 'BROKERAGE_005'},
        **fetch_retry_args
    )

    # --- PARALLEL PROCESSING: Analyze Portfolios ---

    analyze_1 = PythonOperator(
        task_id='analyze_portfolio_1',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_1') }}"}
    )

    analyze_2 = PythonOperator(
        task_id='analyze_portfolio_2',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_2') }}"}
    )

    analyze_3 = PythonOperator(
        task_id='analyze_portfolio_3',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_3') }}"}
    )

    analyze_4 = PythonOperator(
        task_id='analyze_portfolio_4',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_4') }}"}
    )

    analyze_5 = PythonOperator(
        task_id='analyze_portfolio_5',
        python_callable=analyze_portfolio,
        op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_5') }}"}
    )

    # --- FAN IN STAGE: Aggregate and Generate Orders ---

    aggregate = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance
    )

    generate_orders = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_trade_orders
    )

    # --- DEPENDENCIES ---

    # Define the parallel paths
    fetch_1 >> analyze_1
    fetch_2 >> analyze_2
    fetch_3 >> analyze_3
    fetch_4 >> analyze_4
    fetch_5 >> analyze_5

    # Fan-in to aggregation
    [analyze_1, analyze_2, analyze_3, analyze_4, analyze_5] >> aggregate

    # Final step
    aggregate >> generate_orders