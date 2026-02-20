# import the libraries
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

# Defining DAG arguments
default_args = {
    'owner': 'Your name',
    'start_date': datetime(2024, 1, 1),
    'email': ['your email'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Defining DAG
dag = DAG(
    dag_id='transform_and_load_dag',
    default_args=default_args,
    description='Transform and Load DAG',
    schedule=None,
)

# define task
extract = BashOperator(
    task_id='extract',
    bash_command='echo "Extracting data..."',
    dag=dag,
)

# define the second task to transform the data
transform_and_load = BashOperator(
    task_id='transform_and_load',
    bash_command='echo "Transforming and loading data..."',
    dag=dag,
)

# task pipeline
extract >> transform_and_load
