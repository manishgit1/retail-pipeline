from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    '1_data_generator_trigger',
    default_args=default_args,
    description='Generates random data into Kafka',
    schedule_interval=None,
    start_date=days_ago(1),
    tags=['retail', 'generator'],
    catchup=False,
) as dag:

    generate_data = BashOperator(
        task_id='generate_data',
        bash_command='python /opt/airflow/producer/producer.py --num-records 100 --sleep 0.1'
    )
