import duckdb
import os


with duckdb.connect(os.environ["DATABASE_PATH"]) as con:
    print("Connected to MotherDuck!")

    print(con.execute("SHOW TABLES").fetchall())
