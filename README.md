# ShopVerse Daily Data Engineering Pipeline

This project implements a full end-to-end Airflow batch pipeline.

## Required Variables
- shopverse_data_base_path = C:/Users/ashri/airflow/data
- shopverse_min_order_threshold = 10

## Required Connection
- postgres_dwh (Postgres, DB = dwh_shopverse)

## Input Files
Place files daily:
- customers_20250101.csv
- products_20250101.csv
- orders_20250101.json

## Trigger DAG
airflow dags trigger shopverse_daily_pipeline

## Backfill
airflow dags backfill -s 2025-01-01 -e 2025-01-03 shopverse_daily_pipeline

## Data Quality Checks
- dim_customers must not be empty
- fact_orders must not be empty
- No NULL customer_id or product_id
