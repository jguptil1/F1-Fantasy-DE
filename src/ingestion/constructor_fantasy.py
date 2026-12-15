from pathlib import Path
import duckdb
import pandas as pd
import os
import requests

import logging

from src.database.get_connection import get_connection


logger = logging.getLogger(__name__)


def get_constructor_files():

    logger.info("Retrieving constructor fantasy files")

    url = os.environ["CONSTRUCTOR_FANTASY_URL"]

    response = requests.get(url, timeout=30)
    response.raise_for_status()

    files = response.json()

    csv_files = [
        file for file in files
        if file["type"] == "file"
        and file["name"].endswith(".csv")
    ]

    if not csv_files:
        raise ValueError("No constructor fantasy CSV files found")

    logger.info("Found %s constructor fantasy files", len(csv_files))

    return csv_files


def extract_constructor_data(files) -> pd.DataFrame:

    dfs = []

    for file in files:

        logger.info("Extracting %s", file["name"])

        df = pd.read_csv(file["download_url"])

        dfs.append(df)

        logger.info(
            "Extracted %s rows from %s",
            len(df),
            file["name"]
        )

    constructor_fantasy_df = pd.concat(dfs, ignore_index=True)

    logger.info(
        "Combined constructor fantasy data: %s rows",
        len(constructor_fantasy_df)
    )

    return constructor_fantasy_df


def validate_constructor_data(df: pd.DataFrame) -> None:

    logger.info("Starting constructor fantasy data validation")

    # 1. Validate dataframe
    if df.empty:
        raise ValueError("Constructor fantasy dataframe is empty")

    # 2. Retrieve expected schema
    with get_connection() as con:
        schema = con.execute("""
            DESCRIBE raw.constructor_fantasy
        """).df()

    expected_columns = set(schema["column_name"])
    actual_columns = set(df.columns)

    # 3. Validate columns
    missing = expected_columns - actual_columns
    unexpected = actual_columns - expected_columns

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    if unexpected:
        raise ValueError(f"Unexpected columns: {sorted(unexpected)}")

    if df.columns.duplicated().any():
        raise ValueError("Duplicate column names detected")

    logger.info("Column validation passed")

    # 4. Validate primary keys
    primary_key = ["year", "race", "id"]

    if df[primary_key].isna().any().any():
        raise ValueError("Missing primary key values")

    if df.duplicated(subset=primary_key).any():
        raise ValueError("Duplicate primary keys detected")

    logger.info("Primary key validation passed")

    # 5. Validate data types locally
    with duckdb.connect(":memory:") as con:

        con.register("incoming_data", df)

        for row in schema.itertuples(index=False):

            column = str(row.column_name)
            dtype = str(row.column_type)
            col = '"' + column.replace('"', '""') + '"'

            condition = f"""
                {col} IS NOT NULL
                AND TRY_CAST({col} AS {dtype}) IS NULL
            """

            if dtype == "INTEGER":
                condition += f"""
                    OR TRY_CAST({col} AS DOUBLE)
                    != TRUNC(TRY_CAST({col} AS DOUBLE))
                """

            result = con.execute(f"""
                SELECT COUNT(*)
                FROM incoming_data
                WHERE {condition}
            """).fetchone()

            if result is None:
                raise RuntimeError("Validation query returned no result")

            invalid = result[0]
            
            if invalid > 0:
                raise ValueError(
                    f"Column {column} has {invalid} "
                    f"invalid values for type {dtype}"
                )

    logger.info("Data type validation passed")
    logger.info(
        "Constructor fantasy validation complete: %s rows, %s columns",
        len(df),
        len(df.columns)
    )


def load_raw_constructor_data(df: pd.DataFrame) -> int:


    #returned int will indicate the number of rows successfully loaded into the DB

    logger.info("Starting raw constructor fantasy data load")

    with get_connection() as con:

        con.register("incoming_data", df)

        con.execute("BEGIN TRANSACTION")

        try:

            # Removes every record from the existing driver fantasy table within the transaction.
            con.execute("""
                DELETE FROM raw.constructor_fantasy
            """)

            # Insert new records
            # BY NAME tries to match by column name and not position of the column

            con.execute("""
                INSERT INTO raw.constructor_fantasy BY NAME
                SELECT *
                FROM incoming_data
            """)

            con.execute("COMMIT")

        except Exception:

            con.execute("ROLLBACK") #undoes uncommitted work

            logger.exception("Constructor fantasy data load failed")

            raise #re-raises the original exception for Airflow so that it knows the task failed

    logger.info(
        "Successfully loaded %s constructor fantasy rows",
        len(df)
    )

    return len(df)


def ingest_constructor_fantasy():

    files = get_constructor_files()

    df = extract_constructor_data(files)

    validate_constructor_data(df)

    rows_loaded = load_raw_constructor_data(df)

    return {
        "files_processed": len(files),
        "rows_loaded": rows_loaded
    }


if __name__ == "__main__":

    logging.basicConfig(level=logging.INFO)

    ingest_constructor_fantasy()