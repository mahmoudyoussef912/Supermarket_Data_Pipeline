from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default arguments for the DAG tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 5, 10),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG Definition
dag = DAG(
    'supermarket_etl_pipeline',
    default_args=default_args,
    description='Automated Supermarket ETL Pipeline (Simulator -> HDFS -> Spark -> Snowflake)',
    schedule_interval=timedelta(days=1), # Runs daily
    catchup=False
)

# Task 1: Generate synthetic transaction data
t1 = BashOperator(
    task_id='data_simulation',
    bash_command='python3 /opt/airflow/scripts/simulator.py',
    dag=dag,
)

# Task 2: Trigger Spark job inside the spark-master container
# This uses 'docker exec' to bridge Airflow and the Spark Cluster
t2 = BashOperator(
    task_id='spark_processing_to_snowflake',
    bash_command="""
    docker exec spark-master /spark/bin/spark-submit \
    --master local \
    --jars /opt/spark/jars/snowflake-jdbc-3.13.22.jar,/opt/spark/jars/spark-snowflake_2.12-2.9.0-spark_3.1.jar \
    /opt/spark/scripts/spark_etl.py
    """,
    dag=dag,
)

# Set task dependencies
t1 >> t2