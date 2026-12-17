CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.jolpica_calendar (
    code                 VARCHAR,
    title                VARCHAR,
    timestamp            TIMESTAMPTZ,
    local_timestamp      VARCHAR,
    timezone             VARCHAR,
    results_url          VARCHAR,
    laps_url             VARCHAR,
    round_id             VARCHAR,
    round_number         INTEGER,
    round_name           VARCHAR,
    circuit_id           VARCHAR,
    season_year          INTEGER,
    source               VARCHAR,
    source_timestamp     TIMESTAMPTZ,
    ingested_at          TIMESTAMPTZ,
    circuit_name         VARCHAR,
    circuit_locality     VARCHAR,
    circuit_country_code VARCHAR,
    circuit_country      VARCHAR,
    circuit_country_flag VARCHAR,
    circuit_latitude     DOUBLE,
    circuit_longitude    DOUBLE,
    circuit_altitude     DOUBLE
);