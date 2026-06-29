-- Runs once at Postgres container init (docker-entrypoint-initdb.d).
-- The primary database "football" (the warehouse) is created by the
-- POSTGRES_DB env var. Here we add a separate database + role for Airflow's
-- own metadata, so the warehouse and the orchestrator never share state.
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow OWNER airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
