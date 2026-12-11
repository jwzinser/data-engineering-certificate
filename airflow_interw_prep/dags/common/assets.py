"""Assets (called Datasets in Airflow 2) shared between DAGs.

A producer task declares ``outlets=[DAILY_SALES_SUMMARY]``; a consumer DAG uses
``schedule=[DAILY_SALES_SUMMARY]`` and runs every time the producer succeeds.
This is data-aware scheduling: no sensors, no fixed times.
"""
from airflow.sdk import Asset

DAILY_SALES_SUMMARY = Asset("postgres://postgres:5432/warehouse/analytics/daily_sales_summary")
