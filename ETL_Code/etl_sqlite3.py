import sqlite3
import pandas as pd

conn = sqlite3.connect('STAFF.db')
table_name = 'INSTRUCTOR'
attribute_list = ['ID', 'FNAME', 'LNAME', 'CITY', 'CCODE']

file_path = '/home/project/INSTRUCTOR.csv'
df = pd.read_csv(file_path, names = attribute_list)

df.to_sql(table_name, conn, if_exists = 'replace', index = False)
print('Table is ready')

query_statement = f"SELECT * FROM {table_name}"
query_output = pd.read_sql(query_statement, conn)
#print(query_statement)
#print(query_output)

query_statement1 = f"SELECT FNAME FROM {table_name}"
query_output1 = pd.read_sql(query_statement1, conn)
#print(query_statement1)
#print(query_output1)

query_statement2 = f"SELECT count(*) FROM {table_name}"
query_output2 = pd.read_sql(query_statement2, conn)
#print(query_statement2)
#print(query_output2)

data_dict = {'ID':[100],
             'FNAME': ['John'],
             'LNAME': ['Doe'],
             'CITY': ['Paris'],
             'CCODE': ['FR']}

data_append = pd.DataFrame(data_dict)
data_append.to_sql(table_name, conn, if_exists = 'append', index = False)
print('Data appended successfully')

# creating new table:
table_name2 = 'Departments'
attribute_list2 = ['DEPT_ID', 'DEP_NAME', 'MANAGER_ID', 'LOC_ID']

df2 = pd.read_csv('/home/project/Departments.csv',names = attribute_list2)
df2.to_sql(table_name2, conn, if_exists = 'replace', index = False)

query_statement3 = f"SELECT * FROM {table_name2}"
query_output3 = pd.read_sql(query_statement3, conn)
print(query_output3)

data_dict2 = {'DEPT_ID': [9],
              'DEP_NAME': ['Quality Assurance'],
              'MANAGER_ID': ['30010'],
              'LOC_ID': ['L0010']}

data_append2 = pd.DataFrame(data_dict2)
data_append2.to_sql(table_name2, conn, if_exists = 'append', index = False)

query_statement4 = f"SELECT * FROM {table_name2}"
query_output4 = pd.read_sql(query_statement4, conn)
print(query_output4)
conn.close()