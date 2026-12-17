from pathlib import Path
import duckdb
import pandas as pd
import os
import requests
import time

from typing import Any, cast

from datetime import datetime

import logging

from src.database.get_connection import get_connection

logger = logging.getLogger(__name__)


def get_years():
    current_year = datetime.now().year
    return range(2023, current_year + 2)


def get_espn():

    schedules = []

    for year in get_years():

        print(f"Pulling ESPN calendar year: {year}")

        current_year = datetime.now().year
        base_url = "https://site.api.espn.com/apis/site/v2/sports/racing/f1/scoreboard"

        logger.info("Retrieving ESPN calendar for %s", year)

        response = requests.get(
            base_url,
            params={"dates": year},
            timeout=30
        )

        if response.status_code == 404 and year == current_year + 1:
            logger.warning("ESPN calendar for %s is not yet available", year)
            continue

        response.raise_for_status()

        data = response.json()
        events = data.get("events", [])

        if not events:

            if year == current_year + 1:
                logger.warning("ESPN returned no events for %s", year)
                continue

            logger.error("ESPN returned no events for historical/current season %s", year)
            raise ValueError(f"No ESPN calendar events for {year}")

        logger.info(
            "ESPN returned %s events for %s",
            len(events),
            year
        )

        schedule_df = pd.json_normalize(
            data["events"],
            record_path=["competitions"],
            meta=["id", "name", ["season", "year"]],
            meta_prefix="event_",
            sep="_"
        )

        keep_cols = [
            "id",
            "event_id",
            "event_name",
            "event_season_year",
            "date",
            "timeValid",
            "type_id",
            "type_abbreviation",
            "status_type_id",
            "status_type_name",
            "status_type_state",
            "status_type_completed",
            "status_type_description"
        ]

        schedule = schedule_df[keep_cols].copy()

        schedule["date"] = pd.to_datetime(
            schedule["date"],
            utc=True
        )



        schedule["source"] = "espn"
        schedule["ingested_at"] = pd.Timestamp.now(tz="UTC")

        schedules.append(schedule)
        logger.info(
            "Successfully parsed ESPN calendar for %s: %s scheduled activities",
            year,
            len(schedule_df)
        )


    schedule_df = pd.concat(schedules, ignore_index=True)

    print(schedule_df.shape)



    schedule_df.to_csv("data/test_espn_schedule.csv", index=False)

    logger.info(
        "ESPN calendar ingestion complete: %s total scheduled activities",
        len(schedule_df)
    )

    return schedule_df

def get_jolpica() -> pd.DataFrame:

    base_url = "https://api.jolpi.ca/f1/alpha/schedules"

    valid_years = get_years()

    round_dfs = []
    schedule_dfs = []
    session_dfs = []

    for year in valid_years:

        # Retrieve season data
        time.sleep(0.5)

        print(f"Retrieving Jolpica calendar for {year}")

        response = requests.get(
            f"{base_url}/{year}/",
            headers={"User-Agent": "F1-Fantasy-DE/2.0"},
            timeout=30
        )

        current_year = datetime.now().year

        if response.status_code == 404 and year == current_year + 1:
            logger.warning(f"Calendar for {year} is not yet available.")
            continue



        response.raise_for_status()

        data = response.json()

        events = data["data"]["events"]
        season_year = data["data"]["year"]

        # -----------------------------------------
        # Round DataFrame
        # -----------------------------------------

        round_df = pd.json_normalize(
            events,
            sep="_"
        )

        round_df = round_df.drop(columns=["schedule"])
        round_df["season_year"] = season_year

        # -----------------------------------------
        # Schedule DataFrame
        # -----------------------------------------

        schedule_df = pd.json_normalize(
            events,
            record_path=["schedule"],
            meta=[
                ["round", "id"],
                ["round", "number"],
                ["round", "name"],
                ["circuit", "id"]
            ],
            sep="_",
            errors="ignore"
        )

        schedule_df["season_year"] = season_year

        # -----------------------------------------
        # Session DataFrame
        # -----------------------------------------

        records = cast(
            list[dict[str, Any]],
            schedule_df.to_dict("records")
        )

        session_df = pd.json_normalize(
            records,
            record_path=["sessions"],
            meta=[
                "round_id",
                "round_number",
                "circuit_id",
                "code"
            ],
            sep="_"
        )

        session_df = session_df.rename(
            columns={"code": "schedule_code"}
        )

        session_df["season_year"] = season_year

        # Remove nested sessions from schedule
        schedule_df = schedule_df.drop(columns=["sessions"])

        # -----------------------------------------
        # Timestamp Conversion
        # -----------------------------------------

        schedule_df["timestamp"] = pd.to_datetime(
            schedule_df["timestamp"],
            utc=True
        )

        source_timestamp = pd.to_datetime(
            data["metadata"]["timestamp"],
            utc=True
        )

        ingested_at = pd.Timestamp.now(tz="UTC")

        # -----------------------------------------
        # Ingestion Metadata
        # -----------------------------------------

        for df in [round_df, schedule_df, session_df]:

            df["source"] = "jolpica"
            df["source_timestamp"] = source_timestamp
            df["ingested_at"] = ingested_at

        # -----------------------------------------
        # Store Season DataFrames
        # -----------------------------------------

        round_dfs.append(round_df)
        schedule_dfs.append(schedule_df)
        session_dfs.append(session_df)

        print(
            f"{year}: "
            f"{len(round_df)} rounds, "
            f"{len(schedule_df)} schedules, "
            f"{len(session_df)} sessions"
        )

    # ---------------------------------------------
    # Combine All Seasons
    # ---------------------------------------------

    round_df = pd.concat(round_dfs, ignore_index=True)
    schedule_df = pd.concat(schedule_dfs, ignore_index=True)
    session_df = pd.concat(session_dfs, ignore_index=True)

    if schedule_df["round_id"].isna().any():
        raise ValueError(f"Missing round IDs for {year}")

    if schedule_df["circuit_id"].isna().any():
        raise ValueError(f"Missing circuit IDs for {year}")



    circuit_cols = [
        "round_id",
        "circuit_name",
        "circuit_locality",
        "circuit_country_code",
        "circuit_country",
        "circuit_country_flag",
        "circuit_latitude",
        "circuit_longitude",
        "circuit_altitude"
    ]

    schedule_df = schedule_df.merge(
        round_df[circuit_cols],
        on="round_id",
        how="left",
        validate="many_to_one"
    )

    schedule_df.to_csv("data/jolpica_schedule.csv", index=False)

    return schedule_df







if __name__ == "__main__":


    espn_schedule = get_espn()
    jolpica_schedule = get_jolpica()


  








