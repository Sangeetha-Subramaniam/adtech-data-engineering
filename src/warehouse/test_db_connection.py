from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
import os

connection_url = URL.create(
    "postgresql+psycopg2",
    username="postgres",
    password=os.environ["DB_PASSWORD"],
    host="localhost",
    port=5432,
    database="adtech_warehouse"
)

engine = create_engine(connection_url)

with engine.connect() as connection:
    result = connection.execute(text("SELECT version()"))
    print("PostgreSQL Connection Successful!")
    print(result.fetchone()[0])