from airflow.sdk import dag, task
from datetime import datetime, timezone
from pathlib import Path
import os

ROOT = Path(os.environ.get("F1_TEST_ROOT", str(Path(__file__).resolve().parents[1] / "data"))).expanduser().resolve()
SOURCE = "https://github.com/jguptil1/f1-fantasy-tables.git"

@dag(
    dag_id="fantasy_raw_ingestion",
    start_date=datetime(2026, 12, 14, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
)
def fantasy_raw_ingestion():
    @task
    def extract():
        import csv
        import subprocess
        import tempfile
        landing = ROOT / "landing"
        landing.mkdir(parents=True, exist_ok=True)
        snapshot = Path(tempfile.mkdtemp(prefix="fantasy-", dir=landing))
        subprocess.run(["git", "clone", "--depth", "1", SOURCE, str(snapshot)], check=True)
        manifest = []
        for kind, prefix in [("drivers", "driver"), ("constructors", "constructor")]:
            for year in range(2023, 2027):
                file = snapshot / "tables" / kind / f"{prefix}_{year}.csv"
                with file.open(newline="", encoding="utf-8") as f:
                    reader = csv.reader(f)
                    header = next(reader)
                    count = 0
                    for row in reader:
                        if len(row) != len(header):
                            raise ValueError(f"Malformed row in {file}")
                        count += 1
                if count == 0:
                    raise ValueError(f"Empty source {file}")
                manifest.append({"path": str(file), "table": file.stem, "rows": count})
        return manifest

    @task
    def load(manifest):
        import duckdb
        with duckdb.connect(str(ROOT / "fantasy_test.duckdb")) as con:
            con.execute("CREATE SCHEMA IF NOT EXISTS raw")
            con.begin()
            try:
                for item in manifest:
                    con.execute(f'CREATE OR REPLACE TABLE raw."{item["table"]}" AS SELECT * FROM read_csv(?, header=true, all_varchar=true)', [item["path"]])
                con.commit()
            except Exception:
                con.rollback()
                raise
        return manifest

    @task
    def validate(manifest):
        import duckdb
        with duckdb.connect(str(ROOT / "fantasy_test.duckdb"), read_only=True) as con:
            for item in manifest:
                count = con.execute(f'SELECT COUNT(*) FROM raw."{item["table"]}"').fetchone()[0]
                if count != item["rows"]:
                    raise ValueError(f"Row count mismatch: {item['table']}")
                print(f'{item["table"]}: {count} rows')
        print(f'Validated {len(manifest)} tables; {sum(i["rows"] for i in manifest)} total rows')

    validate(load(extract()))

fantasy_raw_ingestion()
