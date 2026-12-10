import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Sample data
data = {
    "click_id": ["CLK-001", "CLK-002", "CLK-003"],
    "campaign_id": [1001, 1002, 1003],
    "revenue": [10.50, 20.75, 15.25]
}

# Convert dictionary to Pandas DataFrame
df = pd.DataFrame(data)

# Convert Pandas DataFrame to PyArrow Table
table = pa.Table.from_pandas(df)

# Write Parquet file
pq.write_table(
    table,
    "data/silver/test_clicks"
    ".parquet"
)

print("Parquet file written successfully!")