CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.espn_calendar (
    id                      VARCHAR,
    event_id                VARCHAR,
    event_name              VARCHAR,
    event_season_year       INTEGER,
    date                    TIMESTAMPTZ,
    timeValid               BOOLEAN,
    type_id                 VARCHAR,
    type_abbreviation       VARCHAR,
    status_type_id          VARCHAR,
    status_type_name        VARCHAR,
    status_type_state       VARCHAR,
    status_type_completed   BOOLEAN,
    status_type_description VARCHAR
);