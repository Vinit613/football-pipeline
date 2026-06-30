-- Warehouse schema for the football-pipeline.
-- Idempotent (CREATE ... IF NOT EXISTS) so it is safe to run on every pipeline
-- start. Three layers + a control/observability layer:
--   structured.*  cleaned, typed, normalised tables (Spark transform output)
--   curated.*     purpose-built analytical datasets (metrics + xG)
--   meta.*        ingest/transform lineage, run metrics, data-quality results

CREATE SCHEMA IF NOT EXISTS structured;
CREATE SCHEMA IF NOT EXISTS curated;
CREATE SCHEMA IF NOT EXISTS meta;

-- ─────────────────────────── structured layer ───────────────────────────
CREATE TABLE IF NOT EXISTS structured.teams (
    team_id     INTEGER PRIMARY KEY,
    team_name   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS structured.players (
    player_id   INTEGER PRIMARY KEY,
    player_name TEXT NOT NULL,
    country     TEXT
);

CREATE TABLE IF NOT EXISTS structured.matches (
    match_id         INTEGER PRIMARY KEY,
    competition_id   INTEGER NOT NULL,
    season_id        INTEGER NOT NULL,
    competition_name TEXT,
    season_name      TEXT,
    match_date       DATE,
    kick_off         TEXT,
    home_team_id     INTEGER,
    home_team        TEXT,
    away_team_id     INTEGER,
    away_team        TEXT,
    home_score       INTEGER,
    away_score       INTEGER,
    stadium          TEXT,
    referee          TEXT
);

CREATE TABLE IF NOT EXISTS structured.events (
    event_id            TEXT PRIMARY KEY,
    match_id            INTEGER NOT NULL,
    event_index         INTEGER,
    period              INTEGER,
    timestamp           TEXT,
    minute              INTEGER,
    second              INTEGER,
    type                TEXT,
    possession          INTEGER,
    possession_team_id  INTEGER,
    play_pattern        TEXT,
    team_id             INTEGER,
    player_id           INTEGER,
    position            TEXT,
    location_x          DOUBLE PRECISION,
    location_y          DOUBLE PRECISION,
    duration            DOUBLE PRECISION,
    under_pressure      BOOLEAN,
    out                 BOOLEAN
);

CREATE TABLE IF NOT EXISTS structured.shots (
    event_id        TEXT PRIMARY KEY,
    match_id        INTEGER NOT NULL,
    team_id         INTEGER,
    player_id       INTEGER,
    period          INTEGER,
    minute          INTEGER,
    second          INTEGER,
    x               DOUBLE PRECISION,
    y               DOUBLE PRECISION,
    end_x           DOUBLE PRECISION,
    end_y           DOUBLE PRECISION,
    end_z           DOUBLE PRECISION,
    statsbomb_xg    DOUBLE PRECISION,
    body_part       TEXT,
    technique       TEXT,
    shot_type       TEXT,
    outcome         TEXT,
    is_goal         BOOLEAN,
    first_time      BOOLEAN,
    under_pressure  BOOLEAN,
    follows_dribble BOOLEAN,
    follows_key_pass BOOLEAN,
    open_play       BOOLEAN,
    play_pattern    TEXT
);

CREATE TABLE IF NOT EXISTS structured.passes (
    event_id        TEXT PRIMARY KEY,
    match_id        INTEGER NOT NULL,
    team_id         INTEGER,
    player_id       INTEGER,
    recipient_id    INTEGER,
    period          INTEGER,
    minute          INTEGER,
    second          INTEGER,
    x               DOUBLE PRECISION,
    y               DOUBLE PRECISION,
    end_x           DOUBLE PRECISION,
    end_y           DOUBLE PRECISION,
    length          DOUBLE PRECISION,
    angle           DOUBLE PRECISION,
    height          TEXT,
    body_part       TEXT,
    pass_type       TEXT,
    outcome         TEXT,
    is_completed    BOOLEAN,
    under_pressure  BOOLEAN
);

-- ──────────────────────────── curated layer ─────────────────────────────
-- Every shot scored by our own xG model, stored beside StatsBomb's own xG so
-- the two can be compared directly.
CREATE TABLE IF NOT EXISTS curated.shots_xg (
    event_id      TEXT PRIMARY KEY,
    match_id      INTEGER NOT NULL,
    team_id       INTEGER,
    team_name     TEXT,
    player_id     INTEGER,
    player_name   TEXT,
    minute        INTEGER,
    x             DOUBLE PRECISION,
    y             DOUBLE PRECISION,
    distance      DOUBLE PRECISION,   -- pitch units (StatsBomb yards) to goal centre
    angle         DOUBLE PRECISION,   -- radians subtended by the goal mouth
    is_header     BOOLEAN,
    body_part     TEXT,
    open_play     BOOLEAN,
    first_time    BOOLEAN,
    under_pressure BOOLEAN,
    follows_key_pass BOOLEAN,
    is_goal       BOOLEAN,
    statsbomb_xg  DOUBLE PRECISION,   -- StatsBomb's published xG
    model_xg      DOUBLE PRECISION    -- our trained logistic-regression xG
);

-- Per-player xG summary (handy for "over/under-performers").
CREATE TABLE IF NOT EXISTS curated.player_xg_summary (
    player_id        INTEGER,
    player_name      TEXT,
    team_name        TEXT,
    shots            INTEGER,
    goals            INTEGER,
    sum_model_xg     DOUBLE PRECISION,
    sum_statsbomb_xg DOUBLE PRECISION,
    goals_minus_model_xg DOUBLE PRECISION
);

-- Pass network: edges (passer -> recipient counts) and nodes (avg positions).
CREATE TABLE IF NOT EXISTS curated.pass_network_edges (
    match_id     INTEGER NOT NULL,
    team_id      INTEGER,
    team_name    TEXT,
    passer_id    INTEGER,
    passer_name  TEXT,
    recipient_id INTEGER,
    recipient_name TEXT,
    pass_count   INTEGER
);

CREATE TABLE IF NOT EXISTS curated.pass_network_nodes (
    match_id    INTEGER NOT NULL,
    team_id     INTEGER,
    team_name   TEXT,
    player_id   INTEGER,
    player_name TEXT,
    avg_x       DOUBLE PRECISION,
    avg_y       DOUBLE PRECISION,
    touches     INTEGER
);

-- Pressing / pressure intensity per team per match.
CREATE TABLE IF NOT EXISTS curated.pressing (
    match_id              INTEGER NOT NULL,
    team_id               INTEGER,
    team_name             TEXT,
    pressures             INTEGER,
    pressures_opp_half    INTEGER,
    pressure_share_opp_half DOUBLE PRECISION,
    pressures_per_90      DOUBLE PRECISION,
    ppda                  DOUBLE PRECISION  -- opp passes / our defensive actions (pressing proxy)
);

-- ─────────────────────────── meta / control ─────────────────────────────
-- What has been ingested (raw layer lineage) -> drives incremental transform.
CREATE TABLE IF NOT EXISTS meta.ingest_log (
    competition_id INTEGER NOT NULL,
    season_id      INTEGER NOT NULL,
    match_id       INTEGER NOT NULL,
    raw_key        TEXT,
    status         TEXT,          -- fetched | skipped_exists
    run_id         TEXT,
    ingested_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (match_id)
);

-- What has been transformed into the structured layer.
CREATE TABLE IF NOT EXISTS meta.transform_log (
    match_id       INTEGER PRIMARY KEY,
    competition_id INTEGER,
    season_id      INTEGER,
    run_id         TEXT,
    n_events       INTEGER,
    transformed_at TIMESTAMPTZ DEFAULT now()
);

-- Per-run, per-stage observability metrics (-> CloudWatch metrics in prod).
CREATE TABLE IF NOT EXISTS meta.run_metrics (
    run_id      TEXT NOT NULL,
    stage       TEXT NOT NULL,
    status      TEXT,             -- success | failed
    rows_in     BIGINT,
    rows_out    BIGINT,
    duration_sec DOUBLE PRECISION,
    started_at  TIMESTAMPTZ,
    ended_at    TIMESTAMPTZ,
    detail      JSONB,
    PRIMARY KEY (run_id, stage)
);

-- Data-quality check results (-> visible failures, drives DAG task failure).
CREATE TABLE IF NOT EXISTS meta.dq_results (
    run_id     TEXT NOT NULL,
    stage      TEXT NOT NULL,
    check_name TEXT NOT NULL,
    severity   TEXT,              -- CRITICAL | WARNING
    passed     BOOLEAN,
    observed   DOUBLE PRECISION,
    expected   TEXT,
    detail     TEXT,
    checked_at TIMESTAMPTZ DEFAULT now()
);
