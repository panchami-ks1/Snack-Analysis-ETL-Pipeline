from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'snack_etl_dag',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
)

run_etl = BashOperator(
    task_id='run_snack_etl',
    bash_command='python /opt/airflow/etl/snack_etl.py',
    dag=dag
)