import pyarrow.parquet as pq

# Read Parquet file
table = pq.read_table("data/silver/test_clicks.parquet")

# Convert to Pandas DataFrame
df = table.to_pandas()

# Display data
print(df)

# Display schema
print(table.schema)

# Display record count
print("Total Records:", table.num_rows)