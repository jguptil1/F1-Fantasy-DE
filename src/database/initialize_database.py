from pathlib import Path
from src.database.get_connection import get_connection


def initialize_database():

    ddl_path = Path("sql/ddl")

    with get_connection() as con:

        for file in sorted(ddl_path.rglob("*.sql")):

            con.execute(file.read_text())

            print(f"Executed: {file.name}")


if __name__ == "__main__":
    initialize_database()
