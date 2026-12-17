from airflow.sdk import dag, task #type:ignore
from datetime import datetime, timezone, timedelta
from pathlib import Path
import os


from src.ingestion.calendar import get_espn, get_jolpi

@dag(
    dag_id="calendar_raw_ingestion",
    description="Ingest raw calendar data accross mutliple APIs",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5)
    },
    tags=["fantasy", "raw", "ingestion"]
)
def fantasy_raw_ingestion():

    #espn
    @task
    def espn_cal_ingestion():
        return get_espn()


    #jolpica

    @task
    def jolpica_cal_ingestion():
        return get_jolpi()

    espn_cal_ingestion()
    jolpica_cal_ingestion()

fantasy_raw_ingestion()