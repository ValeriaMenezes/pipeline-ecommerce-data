from airflow.decorators import dag
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2026, 3, 13),
    catchup=False,
    tags=['ecommerce', 'pyspark'],
    description='Pipeline to generate, transform and load e-commerce sales data using PySpark'
)

def ecommerce_daily_pipeline():

    generate_raw_data = BashOperator(
        task_id='generate_raw_data',
        bash_command='python /opt/airflow/dags/generate_data.py'  
    )

    process_data_spark = BashOperator(
        task_id='process_data_spark',
        bash_command='python /opt/airflow/dags/transform_sales_data.py' 
    )
    archive_data = BashOperator(
        task_id='archive_data',
        bash_command='mkdir -p /opt/airflow/data/archive && mv /opt/airflow/data/landing/sales_*.json /opt/airflow/data/archive/', 
    )

    generate_raw_data >> process_data_spark >> archive_data

dag_instance = ecommerce_daily_pipeline()

