from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,  # Default to no retries, override for fetch tasks
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'financial_portfolio_rebalancing',
    default_args=default_args,
    description='Financial Portfolio Rebalancing Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['finance', 'portfolio', 'rebalancing'],
) as dag:

    # Function definitions for each step
    def fetch_brokerage_holdings(brokerage_id, **context):
        """Fetch holdings from a brokerage account via API."""
        # In production: implement actual API call with authentication
        # Simulated response structure
        holdings = {
            'brokerage_id': brokerage_id,
            'timestamp': datetime.now().isoformat(),
            'holdings': [
                {'symbol': 'AAPL', 'quantity': 100, 'current_price': 175.50},
                {'symbol': 'GOOGL', 'quantity': 50, 'current_price': 140.25},
                {'symbol': 'MSFT', 'quantity': 75, 'current_price': 378.90}
            ]
        }
        # Push to XCom for downstream tasks
        return holdings

    def analyze_portfolio(holdings_data, **context):
        """Analyze portfolio holdings and compute metrics."""
        # In production: implement actual portfolio analysis logic
        total_value = sum(h['quantity'] * h['current_price'] for h in holdings_data['holdings'])
        analysis = {
            'brokerage_id': holdings_data['brokerage_id'],
            'total_value': total_value,
            'holdings_count': len(holdings_data['holdings']),
            'recommendation': 'HOLD'  # Simplified
        }
        return analysis

    def aggregate_and_rebalance(**context):
        """Aggregate all portfolio analyses and compute rebalancing trades."""
        # Pull all analysis results from XCom
        ti = context['ti']
        analyses = []
        for i in range(1, 6):
            analysis = ti.xcom_pull(task_ids=f'analyze_portfolio_{i}')
            if analysis:
                analyses.append(analysis)
        
        # In production: implement actual rebalancing algorithm
        total_value = sum(a['total_value'] for a in analyses)
        target_allocation = {
            'AAPL': 0.40,
            'GOOGL': 0.30,
            'MSFT': 0.30
        }
        
        rebalancing_plan = {
            'timestamp': datetime.now().isoformat(),
            'total_value': total_value,
            'target_allocation': target_allocation,
            'current_allocations': analyses,
            'trades': []
        }
        return rebalancing_plan

    def generate_trade_orders(rebalancing_plan, **context):
        """Generate trade orders from rebalancing plan."""
        # In production: implement actual order generation logic
        execution_date = context['execution_date']
        filename = f'trade_orders_{execution_date.strftime("%Y%m%d")}.csv'
        
        # Simulate CSV generation
        orders = [
            'symbol,action,quantity,order_type',
            'AAPL,BUY,50,MARKET',
            'GOOGL,SELL,25,MARKET',
            'MSFT,BUY,25,MARKET'
        ]
        
        # In production: write to filesystem/S3
        print(f"Generated trade orders file: {filename}")
        return {'filename': filename, 'orders': orders}

    # Create tasks with parallel fan-out pattern
    fetch_tasks = []
    analyze_tasks = []
    
    for i in range(1, 6):
        brokerage_id = f'BROKERAGE_{i:03d}'
        
        # Fetch task with retries
        fetch_task = PythonOperator(
            task_id=f'fetch_brokerage_holdings_{i}',
            python_callable=fetch_brokerage_holdings,
            op_kwargs={'brokerage_id': brokerage_id},
            retries=2,
            retry_delay=timedelta(minutes=5),
        )
        
        # Analyze task
        analyze_task = PythonOperator(
            task_id=f'analyze_portfolio_{i}',
            python_callable=analyze_portfolio,
            op_kwargs={'holdings_data': "{{ ti.xcom_pull(task_ids='fetch_brokerage_holdings_" + str(i) + "') }}"},
        )
        
        fetch_task >> analyze_task
        fetch_tasks.append(fetch_task)
        analyze_tasks.append(analyze_task)

    # Aggregate task (fan-in)
    aggregate_task = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance,
    )

    # Generate trade orders task
    generate_task = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_trade_orders,
        op_kwargs={'rebalancing_plan': "{{ ti.xcom_pull(task_ids='aggregate_and_rebalance') }}"},
    )

    # Set dependencies for fan-in pattern
    analyze_tasks >> aggregate_task >> generate_task