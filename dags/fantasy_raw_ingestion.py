from airflow.sdk import dag, task #type:ignore
from datetime import datetime, timezone, timedelta
from pathlib import Path
import os


from src.ingestion import driver_fantasy
from src.ingestion import constructor_fantasy

@dag(
    dag_id="fantasy_raw_ingestion",
    description="Ingest raw fantasy driver and constructor data",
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

    #driver fantasy stuff
    @task
    def apache_driver_ingestion():
        from src.ingestion.driver_fantasy import ingest_driver_fantasy
        return ingest_driver_fantasy()


    #constructor fantasy stuff

    @task
    def apache_constructor_ingestion():
        from src.ingestion.constructor_fantasy import ingest_constructor_fantasy

        return ingest_constructor_fantasy()

    apache_driver_ingestion()
    apache_constructor_ingestion()

fantasy_raw_ingestion()
