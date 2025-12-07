from airflow import DAG
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd

BASE_PATH = Variable.get("shopverse_data_base_path", default_var="C:/Users/ashri/airflow/data")
MIN_THRESHOLD = int(Variable.get("shopverse_min_order_threshold", default_var=2))


default_args = {
    "owner": "shopverse",
    "email": ["alerts@shopverse.com"],
    "email_on_failure": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

@dag(
    dag_id="shopverse_daily_pipeline",
    schedule="0 1 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=True,
    default_args=default_args,
)
def shopverse_pipeline():

    wait_customers = FileSensor(
        task_id="wait_for_customers",
        filepath=f"{BASE_PATH}/landing/customers/customers_{{{{ ds_nodash }}}}.csv",
        poke_interval=30,
        timeout=600,
    )

    wait_products = FileSensor(
        task_id="wait_for_products",
        filepath=f"{BASE_PATH}/landing/products/products_{{{{ ds_nodash }}}}.csv",
    )

    wait_orders = FileSensor(
        task_id="wait_for_orders",
        filepath=f"{BASE_PATH}/landing/orders/orders_{{{{ ds_nodash }}}}.json",
    )

    with TaskGroup("staging") as staging:

        @task
        def load_customers(ds_nodash):
            hook = PostgresHook("postgres_dwh")
            df = pd.read_csv(f"{BASE_PATH}/landing/customers/customers_{ds_nodash}.csv")
            hook.run("TRUNCATE stg_customers;")
            df.to_sql("stg_customers", hook.get_sqlalchemy_engine(), if_exists="append", index=False)

        @task
        def load_products(ds_nodash):
            hook = PostgresHook("postgres_dwh")
            df = pd.read_csv(f"{BASE_PATH}/landing/products/products_{ds_nodash}.csv")
            hook.run("TRUNCATE stg_products;")
            df.to_sql("stg_products", hook.get_sqlalchemy_engine(), if_exists="append", index=False)

        @task
        def load_orders(ds_nodash):
            hook = PostgresHook("postgres_dwh")
            df = pd.read_json(f"{BASE_PATH}/landing/orders/orders_{ds_nodash}.json", lines=True)
            hook.run("TRUNCATE stg_orders;")
            df.to_sql("stg_orders", hook.get_sqlalchemy_engine(), if_exists="append", index=False)

        load_customers()
        load_products()
        load_orders()

    with TaskGroup("warehouse") as warehouse:

        @task
        def build_warehouse():
            hook = PostgresHook("postgres_dwh")
            hook.run("""
            TRUNCATE dim_customers, dim_products, fact_orders;

            INSERT INTO dim_customers
            SELECT DISTINCT * FROM stg_customers;

            INSERT INTO dim_products
            SELECT DISTINCT * FROM stg_products;

            INSERT INTO fact_orders
            SELECT 
                o.order_id,
                o.order_timestamp AT TIME ZONE 'UTC',
                o.customer_id,
                o.product_id,
                o.quantity,
                o.total_amount,
                o.currency,
                CASE WHEN currency <> 'USD' THEN TRUE ELSE FALSE END
            FROM (
                SELECT DISTINCT ON (order_id) *
                FROM stg_orders
                WHERE quantity > 0
                ORDER BY order_id, order_timestamp DESC
            ) o
            WHERE customer_id IS NOT NULL AND product_id IS NOT NULL;
            """)

        build_warehouse()

    @task
    def data_quality():
        hook = PostgresHook("postgres_dwh")

        dim_count = hook.get_first("SELECT COUNT(*) FROM dim_customers")[0]
        fact_count = hook.get_first("SELECT COUNT(*) FROM fact_orders")[0]
        null_keys = hook.get_first(
            "SELECT COUNT(*) FROM fact_orders WHERE customer_id IS NULL OR product_id IS NULL"
        )[0]

        if dim_count == 0:
            raise ValueError("dim_customers empty")

        if fact_count == 0:
            raise ValueError("fact_orders empty")

        if null_keys > 0:
            raise ValueError("NULL keys found in fact_orders")

        return fact_count

    @task
    def branch_logic(order_count):
        if order_count < MIN_THRESHOLD:
            return "warn_low_volume"
        else:
            return "normal_completion"

    warn_low_volume = EmptyOperator(task_id="warn_low_volume")
    normal_completion = EmptyOperator(task_id="normal_completion")

    [wait_customers, wait_products, wait_orders] >> staging >> warehouse
    count = data_quality()
    branch_logic(count) >> [warn_low_volume, normal_completion]

shopverse_pipeline()
