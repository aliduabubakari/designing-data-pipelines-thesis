"""
Financial Portfolio Rebalancing DAG.

This DAG fetches holdings from five brokerage accounts, analyzes each portfolio independently,
aggregates the results into a rebalancing plan, and generates trade orders.
Topology: fan_out_fan_in pattern with parallel portfolio analysis followed by aggregation.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# DAG definition
with DAG(
    'financial_portfolio_rebalancing',
    default_args=default_args,
    description='Financial Portfolio Rebalancing - Fan-out/fan-in pattern',
    schedule_interval=None,
    catchup=False,
    start_date=days_ago(1),
    tags=['finance', 'portfolio', 'rebalancing'],
) as dag:

    # Task functions
    def fetch_brokerage_holdings(brokerage_id: str, **context):
        """
        Fetch holdings from a brokerage account via API.
        
        Args:
            brokerage_id: The brokerage account identifier
            
        Returns:
            Dictionary containing holdings data
        """
        # In production: call brokerage API with authentication
        # Simulated response structure
        holdings = {
            'brokerage_id': brokerage_id,
            'timestamp': datetime.now().isoformat(),
            'positions': [
                {'symbol': 'AAPL', 'quantity': 100, 'current_value': 17500.0},
                {'symbol': 'MSFT', 'quantity': 50, 'current_value': 12000.0},
                {'symbol': 'GOOGL', 'quantity': 25, 'current_value': 8500.0},
            ],
            'total_value': 38000.0
        }
        # Push to XCom for downstream tasks
        return holdings

    def analyze_portfolio(holdings_data: dict, **context):
        """
        Analyze a single portfolio's holdings.
        
        Args:
            holdings_data: Portfolio holdings from fetch task
            
        Returns:
            Dictionary containing analysis results
        """
        # In production: calculate metrics, risk exposure, drift from targets
        analysis = {
            'brokerage_id': holdings_data['brokerage_id'],
            'total_value': holdings_data['total_value'],
            'position_count': len(holdings_data['positions']),
            'largest_position': max(holdings_data['positions'], 
                                  key=lambda x: x['current_value']),
            'concentration_risk': 'HIGH' if len(holdings_data['positions']) < 3 else 'MEDIUM',
            'recommendation': 'REBALANCE' if holdings_data['total_value'] > 35000 else 'HOLD'
        }
        return analysis

    def aggregate_and_rebalance(**context):
        """
        Aggregate all portfolio analyses and compute rebalancing trades.
        
        Returns:
            Dictionary containing aggregated rebalancing plan
        """
        ti = context['ti']
        
        # Pull analysis from all 5 analyze tasks
        analyses = []
        for i in range(1, 6):
            analysis = ti.xcom_pull(task_ids=f'analyze_portfolio_{i}')
            if analysis:
                analyses.append(analysis)
        
        # In production: optimization algorithm to determine target allocations
        # Simulated aggregation
        total_portfolio_value = sum(a['total_value'] for a in analyses)
        
        rebalancing_plan = {
            'timestamp': datetime.now().isoformat(),
            'total_value': total_portfolio_value,
            'portfolio_count': len(analyses),
            'analyses': analyses,
            'target_allocation': {
                'TECH': 0.60,
                'HEALTHCARE': 0.20,
                'FINANCIALS': 0.20
            },
            'trades_required': len(analyses) * 2,  # Simulated trade count
            'status': 'READY_FOR_ORDER_GENERATION'
        }
        return rebalancing_plan

    def generate_trade_orders(rebalancing_plan: dict, **context):
        """
        Generate trade orders from rebalancing plan and write to CSV.
        
        Args:
            rebalancing_plan: Aggregated rebalancing plan
            
        Returns:
            Path to generated trade orders file
        """
        # In production: create actual trade orders with symbols, quantities, order types
        execution_date = context['execution_date']
        date_str = execution_date.strftime('%Y-%m-%d')
        filename = f'trade_orders_{date_str}.csv'
        
        # Simulate CSV generation
        trade_orders = [
            f"BROKERAGE_001,SELL,AAPL,20,MARKET",
            f"BROKERAGE_001,BUY,MSFT,15,MARKET",
            f"BROKERAGE_002,SELL,GOOGL,10,MARKET",
            f"BROKERAGE_002,BUY,AAPL,25,MARKET",
        ]
        
        # In production: write actual CSV file to shared filesystem/S3
        # with open(f'/tmp/{filename}', 'w') as f:
        #     f.write('\n'.join(trade_orders))
        
        return filename

    # Create tasks
    # Fan-out: 5 parallel fetch tasks (each with retries=2, retry_delay=5min)
    fetch_1 = PythonOperator(
        task_id='fetch_brokerage_holdings_1',
        python_callable=fetch_brokerage_holdings,
        op_args=['BROKERAGE_001'],
        retries=2,
    )

    fetch_2 = PythonOperator(
        task_id='fetch_brokerage_holdings_2',
        python_callable=fetch_brokerage_holdings,
        op_args=['BROKERAGE_002'],
        retries=2,
    )

    fetch_3 = PythonOperator(
        task_id='fetch_brokerage_holdings_3',
        python_callable=fetch_brokerage_holdings,
        op_args=['BROKERAGE_003'],
        retries=2,
    )

    fetch_4 = PythonOperator(
        task_id='fetch_brokerage_holdings_4',
        python_callable=fetch_brokerage_holdings,
        op_args=['BROKERAGE_004'],
        retries=2,
    )

    fetch_5 = PythonOperator(
        task_id='fetch_brokerage_holdings_5',
        python_callable=fetch_brokerage_holdings,
        op_args=['BROKERAGE_005'],
        retries=2,
    )

    # Parallel analysis tasks (one per portfolio)
    analyze_1 = PythonOperator(
        task_id='analyze_portfolio_1',
        python_callable=analyze_portfolio,
    )

    analyze_2 = PythonOperator(
        task_id='analyze_portfolio_2',
        python_callable=analyze_portfolio,
    )

    analyze_3 = PythonOperator(
        task_id='analyze_portfolio_3',
        python_callable=analyze_portfolio,
    )

    analyze_4 = PythonOperator(
        task_id='analyze_portfolio_4',
        python_callable=analyze_portfolio,
    )

    analyze_5 = PythonOperator(
        task_id='analyze_portfolio_5',
        python_callable=analyze_portfolio,
    )

    # Fan-in: aggregate all analyses
    aggregate = PythonOperator(
        task_id='aggregate_and_rebalance',
        python_callable=aggregate_and_rebalance,
    )

    # Final: generate trade orders
    generate = PythonOperator(
        task_id='generate_trade_orders',
        python_callable=generate_trade_orders,
    )

    # Define dependencies (fan-out/fan-in pattern)
    # Fetch -> Analyze (parallel chains)
    fetch_1 >> analyze_1
    fetch_2 >> analyze_2
    fetch_3 >> analyze_3
    fetch_4 >> analyze_4
    fetch_5 >> analyze_5

    # All analyzes -> aggregate (fan-in)
    [analyze_1, analyze_2, analyze_3, analyze_4, analyze_5] >> aggregate

    # Aggregate -> generate
    aggregate >> generate