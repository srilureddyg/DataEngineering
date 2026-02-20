from datetime import datetime, timedelta    
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
import requests
import tarfile
import os
import pandas as pd

# Variables
url = "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Final%20Assignment/tolldata.tgz"
save_path = "/Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/python_etl/staging/tolldata.tgz"
path = "/Users/srilu/Documents/ML_Projects/DataEngineering/airflow/dags/python_etl/staging/"

# DAG arguments
default_args = {
    'owner': "pythonOperator",
    'start_date': datetime(2024, 1, 1),
    'email': ['PythonOperator@test.com'],
    'email_on_failure': False,  # Disable email locally to avoid connection errors
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
with DAG(
    dag_id='python_etl_dag',
    default_args=default_args,
    description='A simple Python ETL DAG with headers',
    schedule=None,  
    catchup=False,  
) as dag:

    # Download dataset
    def download_dataset():
        print("Downloading dataset...")
        response = requests.get(url)
        open(save_path, "wb").write(response.content)
        
    # Untar dataset
    def untar_dataset():
        print("Untarring dataset...")
        with tarfile.open(save_path, "r:*") as tar:
            tar.extractall(path=path)
        
    # Extract CSV with headers
    def extract_data_from_csv():
        print("Extracting CSV data with headers...")
        headers = ["Rowid", "Timestamp", "Vehicle_number", "Vehicle_type"]
        df = pd.read_csv(os.path.join(path, "vehicle-data.csv"), header=None, names=headers)
        df.to_csv(os.path.join(path, "csv_data.csv"), index=False)

    # Extract TSV with headers
    def extract_data_from_tsv():
        print("Extracting TSV data with headers...")
        headers = ["Some_col1", "Some_col2", "TollPlazaID", "Some_col4", "NumberOfAxles", "Some_col6", "TollplazaCode"]
        df = pd.read_csv(os.path.join(path, "tollplaza-data.tsv"), sep="\t", header=None, names=headers)
        # Pick only the needed columns
        df = df[["TollPlazaID", "NumberOfAxles", "TollplazaCode"]]
        df.to_csv(os.path.join(path, "tsv_data.csv"), index=False)
    
    # Extract fixed-width file with headers
    def extract_data_from_fixed_width():
        print("Extracting fixed width data with headers...")
        headers = ["Col1", "Col2", "Payment_type", "Amount"]
        df = pd.read_fwf(os.path.join(path, "payment-data.txt"), header=None, names=headers)
        # Pick only relevant columns
        df = df[["Payment_type", "Amount"]]
        df.to_csv(os.path.join(path, "fixed_width_data.csv"), index=False)

    # Consolidate data
    # consolidate data column-wise
    def consolidate_data():
        print("Consolidating data column-wise...")
        csv_data = pd.read_csv(os.path.join(path, "csv_data.csv"))
        tsv_data = pd.read_csv(os.path.join(path, "tsv_data.csv"))
        fixed_width_data = pd.read_csv(os.path.join(path, "fixed_width_data.csv"))
        
        # Make sure all DataFrames have same number of rows or fill with NaN
        max_rows = max(len(csv_data), len(tsv_data), len(fixed_width_data))
        csv_data = csv_data.reindex(range(max_rows))
        tsv_data = tsv_data.reindex(range(max_rows))
        fixed_width_data = fixed_width_data.reindex(range(max_rows))
        
        # Concatenate columns
        consolidated_data = pd.concat([csv_data, tsv_data, fixed_width_data], axis=1)
        
        consolidated_data.to_csv(os.path.join(path, "extracted_data.csv"), index=False)


    # Transform data
    def transform_data():
        print("Transforming data...")
        df = pd.read_csv(os.path.join(path, "extracted_data.csv"))
        # Now safe to use column name
        if "Vehicle_type" in df.columns:
            df["Vehicle_type"] = df["Vehicle_type"].str.upper()
        elif "Payment_type" in df.columns:
            df["Payment_type"] = df["Payment_type"].str.upper()
        df.to_csv(os.path.join(path, "transformed_data.csv"), index=False)

    # Define tasks
    download_task = PythonOperator(task_id='download_dataset', python_callable=download_dataset)
    untar_task = PythonOperator(task_id='untar_dataset', python_callable=untar_dataset)
    extract_csv_task = PythonOperator(task_id='extract_data_from_csv', python_callable=extract_data_from_csv)
    extract_tsv_task = PythonOperator(task_id='extract_data_from_tsv', python_callable=extract_data_from_tsv)
    extract_fixed_width_task = PythonOperator(task_id='extract_data_from_fixed_width', python_callable=extract_data_from_fixed_width)
    consolidate_task = PythonOperator(task_id='consolidate_data', python_callable=consolidate_data)
    transform_task = PythonOperator(task_id='transform_data', python_callable=transform_data)

    # Set dependencies
    download_task >> untar_task >> extract_csv_task >> extract_tsv_task >> extract_fixed_width_task >> consolidate_task >> transform_task
