import pandas as pd
import numpy as np
import requests
from bs4 import BeautifulSoup
from datetime import datetime
import sqlite3

url= 'https://web.archive.org/web/20230908091635%20/https://en.wikipedia.org/wiki/List_of_largest_banks'
table_attri_ext = ['Name', 'MC_USD_Billion']
table_attri_final = ['Name','MC_USD_Billion','MC_GBP_Billion','MC_EUR_Billion','MC_INR_Billion']
output_csv = './Largest_banks_data.csv'
db_name = 'Banks.db'
table_name = 'Largest_banks'
log_file = 'code_log.txt'

def log_progress(message):
    datetime_format = '%Y-%m-%d %H:%M:%S'
    now = datetime.now()
    timestamp = now.strftime(datetime_format)
    with open(log_file,'a') as f:
        f.write(timestamp + ':' + message + '\n')

def extract(url,table_attri_ext):
    html_page = requests.get(url).text
    data = BeautifulSoup(html_page,'html.parser')
    df = pd.DataFrame(columns=table_attri_ext)
    tables = data.find_all('tbody')
    rows = tables[0].find_all('tr')
    #print(rows[2])
    for row in rows:
        cols = row.find_all('td')
        if len(cols) > 1:
            company = cols[1].find_all('a')[-1].get_text(strip=True)
            print(company)
            data_dict = {'Name': company,
                         'MC_USD_Billion': cols[2].get_text(strip=True)}
            df1 = pd.DataFrame(data_dict, index=[1])
            df = pd.concat([df,df1], ignore_index = True)
        
    return df

def transform(df):
    exchange_rate = pd.read_csv('./exchange_rate.csv')
    dict = exchange_rate.set_index('Currency').to_dict()['Rate']
    
    df['GBP'] = pd.to_numeric(df['MC_USD_Billion'], errors='coerce').mul(0.93).round(2)
    df['EUR'] = pd.to_numeric(df['MC_USD_Billion'], errors='coerce').mul(0.8).round(2)
    df['INR'] = pd.to_numeric(df['MC_USD_Billion'], errors='coerce').mul(82.95).round(2)
    
    df['MC_GBP_Billion'] = pd.to_numeric(df['MC_USD_Billion'], errors='coerce').mul(dict['GBP']).round(2)
    df['MC_EUR_Billion'] = pd.to_numeric(df['MC_USD_Billion'], errors='coerce').mul(dict['EUR']).round(2)
    df['MC_INR_Billion'] = pd.to_numeric(df['MC_USD_Billion'], errors='coerce').mul(dict['INR']).round(2)

    return df

def load_to_csv(df, output_csv):
    df.to_csv(output_csv)

def load_to_db(df, sql_connection, table_name):
    df.to_sql(table_name, sql_connection, if_exists='replace', index=False)

def run_queries(query_statement, sql_connection):
    query_output = pd.read_sql(query_statement, sql_connection)
    print(query_statement)
    print(query_output)

log_progress('Beginning of extract process')
df = extract(url,table_attri_ext)
log_progress('Extract process is complete and starting transform process')
df = transform(df)
print (df.head())
print(df['MC_EUR_Billion'][4])
log_progress('End of tranform process and loading data to Largest_Banks_data.csv')
load_to_csv(df, output_csv)
log_progress('End of loading data to CSV file and setting up sqlite3 connection string')
sql_connection = sqlite3.connect(db_name)
load_to_db(df, sql_connection, table_name)

sql_statement1 = f"SELECT * from {table_name}"
run_queries(sql_statement1,sql_connection)

sql_statement2 = f"SELECT AVG(MC_GBP_Billion) FROM {table_name}"
run_queries(sql_statement2,sql_connection)

sql_statement3 = f"SELECT Name from {table_name} LIMIT 5"
run_queries(sql_statement3,sql_connection)

log_progress("Process Complete.")
sql_connection.close()