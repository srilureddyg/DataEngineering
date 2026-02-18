from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# File paths
input_file = '/etc/passwd'
extracted_file = 'extracted-data.txt'
transformed_file = 'transformed.txt'
output_file = 'data_for_analytics.csv'

def extract():
    print("Inside Extract")
    with open(input_file, 'r') as infile, open(extracted_file, 'w') as outfile:
        for line in infile:
            fields = line.split(':')
            if len(fields) >= 6:
                field_1 = fields[0]
                field_3 = fields[2]
                field_6 = fields[5]
                outfile.write(field_1 + "," + field_3 + "," + field_6 + "\n")

def transform():
    print("Inside Transform")
    with open(extracted_file, 'r') as infile, open(transformed_file, 'w') as outfile:
        for line in infile:
            processed_line = line.replace(':', ',')
            outfile.write(processed_line)

def load():
    print("Inside Load")
    with open(transformed_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            outfile.write(line)

def check():
    print("Inside Check")
    with open(output_file, 'r') as infile:
        for line in infile:
            print(line.strip())

# Default args
default_args = {
    'owner': 'your_name',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    dag_id='my_first_python_etl_dag',  # use underscores for safety
    default_args=default_args,
    description='My first ETL DAG',
    schedule=None,  # manual trigger
    catchup=False
)

# Tasks
extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load,
    dag=dag,
)

check_task = PythonOperator(
    task_id='check',
    python_callable=check,
    dag=dag,
)

# Set dependencies
extract_task >> transform_task >> load_task >> check_task
