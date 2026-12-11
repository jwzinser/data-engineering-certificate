-- Executed by the postgres image only on first start (empty data volume).
-- Keeps our "business" data separate from Airflow's own metadata DB.
CREATE DATABASE warehouse OWNER airflow;
