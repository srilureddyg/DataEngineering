from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime, timedelta
from airflow import DAG

# Default arguments for DAG
default_args = {
    'owner': 'your_name',
    'start_date': datetime(2024, 1, 1),
    #'email': ['your_email@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='ETL_toll_data',
    description='ETL Toll data processing',
    default_args=default_args,
    schedule='@daily',
    catchup=False,  # Avoid backfilling huge number of runs
) as dag:

    # Task: unzip data
    unzip_data = BashOperator(
        task_id='unzip_data',
        bash_command="""
        mkdir -p /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/ &&
        tar -xvf /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/tolldata.tgz -C /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/
        """,
    )

    # Task: extract data from CSV
    extract_data_from_csv = BashOperator(
        task_id='extract_data_from_csv',
        bash_command="""
        awk -F',' '{print $1","$2","$3","$4}' /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/vehicle-data.csv > /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/csv_data.csv
        """,
    )

    # Task: extract data from TSV
    extract_data_from_tsv = BashOperator(
        task_id='extract_data_from_tsv',
        bash_command="""
        awk -F'\t' '{print $5"\t"$3"\t"$7}' \
        /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/tollplaza-data.tsv \
        > /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/tsv_data.csv
        """,
    )

    # Task: extract data from fixed-width file
    extract_data_from_fixed_width = BashOperator(
        task_id='extract_data_from_fixed_width',
        bash_command="""
        awk '{print substr($0, 5, 1)" "substr($0, 3, 1)" "substr($0, 7, 1)}' \
        /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/payment-data.txt \
        > /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/fixed_width_data.csv
        """,
    )

    # Task: consolidate all extracted data
    consolidate_data = BashOperator(
        task_id='consolidate_data',
        bash_command="""
        paste /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/csv_data.csv \
              /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/tsv_data.csv \
              /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/fixed_width_data.csv \
              > /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/extracted_data.csv
        """,
    )

    # Task: transform data
    transform_data = BashOperator(
        task_id='transform_data',
        bash_command="""
        awk '{$4 = toupper($4); print}' /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/extracted_data.csv \
            > /Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/finalassignment/unzipped/transformed_data.txt
        """,
    )

    # Define task dependencies
    unzip_data >> extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data
