import pandas as pd
import numpy as np
import requests
from bs4 import BeautifulSoup
import lxml

URL="https://web.archive.org/web/20230902185326/https://en.wikipedia.org/wiki/List_of_countries_by_GDP_%28nominal%29"

# Replace the column headers with column numbers
tables = pd.read_html(URL)
df = tables[3]
df.head()
df.columns = range(df.shape[1])

# Replace the column headers with column numbers
df.columns = range(df.shape[1])

# Retain columns with index 0 and 2 (name of country and value of GDP quoted by IMF)
df = df[[0, 2]]

# Retain the Rows with index 1 to 10, indicating the top 10 economies of the world.
df = df.iloc[1:11]
#print(df)

# Assign column names as "Country" and "GDP (Million USD)"
df.columns = ["Country", "GDP (Million USD)"]
#print(df)

# Change the data type of the 'GDP (Million USD)' column to integer. Use astype() method.
df['GDP (Million USD)'] = df['GDP (Million USD)'].astype(int)

# Convert the GDP value in Million USD to Billion USD
df['GDP (Million USD)'] = df['GDP (Million USD)']/1000

# Use numpy.round() method to round the value to 2 decimal places.
df['GDP (Million USD)'] = np.round(df['GDP (Million USD)'], 2)

# Rename the column header from 'GDP (Million USD)' to 'GDP (Billion USD)'
df = df.rename(columns={'GDP (Million USD)': 'GDP (Billion USD)'})
print(df.head())

# Load the DataFrame to the CSV file named "Largest_economies.csv"
df.to_csv("Largest_economies.csv", index=False)