import os
import duckdb


def get_connection() -> duckdb.DuckDBPyConnection:

    database_path = os.environ["DATABASE_PATH"]

    return duckdb.connect(database_path)