# Import statements

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


# Define default arguments for the DAG
default_args = {
    'owner': 'your_name',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    dag_id='etl_server_access_log_processing_bash',
    default_args=default_args,
    description='ETL Server Access Log Processing using BashOperator',
    schedule=None,
)

# Download data
url = 'https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Apache%20Airflow/Build%20a%20DAG%20using%20Airflow/web-server-access-log.txt'

download_data = BashOperator(
    task_id='download_data',
    bash_command=f'curl -o /tmp/web-server-access-log.txt {url}',
    dag=dag,
)   

# extract data
extract_data = BashOperator(
    task_id='extract_data',
    bash_command='cut -d " " -f 1,4 /tmp/web-server-access-log.txt > /tmp/extracted_data.txt',
    dag=dag,
)   

# transform data
transform_data = BashOperator(
    task_id='transform_data',
    bash_command= """awk '{$4 = toupper($4); print}' /tmp/extracted_data.txt > /tmp/transformed_data.txt""",
    dag=dag,
)
# load data
load_data = BashOperator(
    task_id='load_data',
    bash_command='cp /tmp/transformed_data.txt /tmp/final_output.txt',
    dag=dag,
)   

# pipeline
download_data >> extract_data >> transform_data >> load_data
