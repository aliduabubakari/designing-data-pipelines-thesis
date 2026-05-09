from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
with DAG(
    dag_id='financial_portfolio_rebalancing',
    description='Financial Portfolio Rebalancing Pipeline',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=['finance', 'portfolio', 'rebalancing'],
) as dag:

    # Function definitions for each step
    def fetch_brokerage_holdings(brokerage_id, **context):
        """Fetch holdings from a brokerage account via API."""
        # In production: use requests library to call brokerage API
        # Simulated response for demonstration
        holdings = {
            'brokerage_id': brokerage_id,
            'timestamp': datetime.now().isoformat(),
            'holdings': [
                {'symbol': 'AAPL', 'quantity': 100, 'value': 18000},
                {'symbol': 'GOOGL', 'quantity': 50, 'value': 8000},
                {'symbol': 'MSFT', 'quantity': 75, 'value': 12000}
            ]
        }
        # Push to XCom for downstream tasks
        context['ti'].xcom_push(key='holdings_data', value=holdings)
        return f"Fetched holdings for {brokerage_id}"

    def analyze_portfolio(brokerage_id, **context):
        """Analyze portfolio holdings and compute metrics."""
        ti = context['ti']
        # Pull holdings data from corresponding fetch task
        holdings = ti.xcom_pull(
            task_ids=f'fetch_{brokerage_id.lower()}',
            key='holdings_data'
        )
        
        # In production: perform actual portfolio analysis
        analysis = {
            'brokerage_id': brokerage_id,
            'total_value': sum(h['value'] for h in holdings['holdings']),
            'asset_allocation': {
                'AAPL': 45.0,
                'GOOGL': 20.0,
                'MSFT': 35.0
            },
            'risk_score': 7.2,
            'recommendations': [
                'Increase diversification',
                'Consider bond allocation'
            ]
        }
        
        ti.xcom_push(key='portfolio_analysis', value=analysis)
        return f"Analyzed portfolio for {brokerage_id}"

    def aggregate_and_rebalance(**context):
        """Aggregate all portfolio analyses and compute rebalancing plan."""
        ti = context['ti']
        analyses = []
        
        # Pull analysis from all 5 analyze tasks
        for i in range(1, 6):
            analysis = ti.xcom_pull(
                task_ids=f'analyze_account_{i}',
                key='portfolio_analysis'
            )
            if analysis:
                analyses.append(analysis)
        
        # In production: implement optimization algorithm
        rebalancing_plan = {
            'timestamp': datetime.now().isoformat(),
            'total_accounts': len(analyses),
            'target_allocation': {
                'stocks': 60.0,
                'bonds': 30.0,
                'cash': 10.0
            },
            'trades_required': 15,
            'estimated_cost': 250.00,
            'accounts_analyzed': [a['brokerage_id'] for a in analyses]
        }
        
        ti.xcom_push(key='rebalancing_plan', value=rebalancing_plan)
        return "Aggregated analyses and created rebalancing plan"

    def generate_trade_orders(**context):
        """Generate trade orders from rebalancing plan."""
        ti = context['ti']
        plan = ti.xcom_pull(
            task_ids='aggregate_and_rebalance',
            key='rebalancing_plan'
        )
        
        # In production: generate actual trade orders
        trade_orders = []
        for account in plan['accounts_analyzed']:
            trade_orders.append({
                'account': account,
                'symbol': 'AGG',  # Aggregate bond ETF
                'action': 'BUY',
                'quantity': 100,
                'estimated_price': 110.50
            })
            trade_orders.append({
                'account': account,
                'symbol': 'SPY',  # S&P 500 ETF
                'action': 'SELL',
                'quantity': 50,
                'estimated_price': 445.30
            })
        
        # Write to CSV file
        date_str = datetime.now().strftime('%Y-%m-%d')
        filename = f"/tmp/trade_orders_{date_str}.csv"
        
        with open(filename, 'w') as f:
            f.write("account,symbol,action,quantity,estimated_price\n")
            for order in trade_orders:
                f.write(f"{order['account']},{order['symbol']},{order['action']},"
                       f"{order['quantity']},{order['estimated_price']}\n")
        
        return f"Generated trade orders: {filename}"

    # Create tasks with proper retry policy for fetch tasks
    fetch_tasks = []
    analyze_tasks = []
    
    # Fan-out: Create parallel fetch and analyze tasks for 5 accounts
    for i in range(1, 6):
        brokerage_id = f"BROKERAGE_00{i}"
        
        # Fetch task with retries
        fetch_task = PythonOperator(
            task_id=f'fetch_{brokerage_id.lower()}',
            python_callable=fetch_brokerage_holdings,
            op_kwargs={'brokerage_id': brokerage_id},
            retries=2,
            retry_delay=timedelta(minutes=5),
            task_group='parallel_accounts',
        )
        fetch_tasks.append(fetch_task)
        
        # Analyze task
        analyze_task = PythonOperator(
            task_id=f'analyze_account_{i}',
            python_callable=analyze_portfolio,
            op_kwargs={'brokerage_id': brokerage_id},
            task_group='parallel_accounts',
        )
        analyze_tasks.append(analyze_task)
        
        # Dependency: fetch -> analyze
        fetch_task >> analyze_task

    # Fan-in: Aggregate all analyses
    aggregate_task = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance,
        task_group='aggregation',
    )
    
    # Final step: Generate trade orders
    generate_task = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_trade_orders,
        task_group='output',
    )

    # Set dependencies: all analyze tasks -> aggregate -> generate
    for analyze_task in analyze_tasks:
        analyze_task >> aggregate_task
    
    aggregate_task >> generate_task