import pandas as pd
import numpy as np
import sqlite3
import requests
from bs4 import BeautifulSoup

URL = 'https://web.archive.org/web/20230902185655/https://en.everybodywiki.com/100_Most_Highly-Ranked_Films'
cvs_path = 'WebScrapping/movies_data/top_50_films.csv'
db_name = 'Movies.db'
table_name = 'Top_50'
df = pd.DataFrame(columns=["Average Rank", "Film", "Year"])
df_RottenTomatoes = pd.DataFrame(columns=["Film", "Year", "Rotten Tomatoes' Top 100"])
count = 0
count_RottenTomatoes = 0

# Loading the webpage for webscraping
html_page = requests.get(URL).text
data = BeautifulSoup(html_page, 'html.parser')

# Scraping the required information
tables = data.find_all('tbody')
rows = tables[0].find_all('tr')

for row in rows[1:]:
    if count<50:
        print(row)
        col = row.find_all('td')
        print(col)
        if len(col) != 0:
            data_dict = {"Average Rank": col[0].contents[0],
                         "Film": col[1].contents[0],
                         "Year": col[2].contents[0]}
            df1 = pd.DataFrame(data_dict, index=[0])
            df = pd.concat([df,df1], ignore_index=True)
            count+=1
        else:
            break
print(df)

# Storing the data to csv file
df.to_csv(cvs_path)

# Storing the data to database table
conn = sqlite3.connect(db_name)
df.to_sql(table_name, conn, if_exists='replace', index=False)
conn.close()

for row in rows[1:]:
    print(row)
    col = row.find_all('td')
    print(col)
    if len(col) != 0 and int(col[1].contents[0]) > 2000:
        data_dict = {"Film": col[1].contents[0],
                        "Year": col[2].contents[0],
                        "Rotten Tomatoes' Top 100": col[3].contents[0]}
        df2 = pd.DataFrame(data_dict, index=[0])
        df_RottenTomatoes = pd.concat([df_RottenTomatoes,df2], ignore_index=True)
        count_RottenTomatoes+=1
    else:
        break
print(df_RottenTomatoes)