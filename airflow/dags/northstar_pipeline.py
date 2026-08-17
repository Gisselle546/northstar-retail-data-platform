from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.timetables.trigger import CronTriggerTimetable

# =========================================================
# 1. FIND THE NORTHSTAR PROJECT
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]


# =========================================================
# 2. DEFINE THE AIRFLOW DAG
# =========================================================

with DAG(
    dag_id="northstar_pipeline",

    schedule=CronTriggerTimetable(
        "0 5 * * *",
        timezone="America/New_York",
    ),

    start_date=pendulum.datetime(
        2026,
        8,
        1,
        tz="America/New_York",
    ),

    catchup=False,

    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },

    tags=[
        "northstar",
        "data-engineering",
        "medallion",
    ],
) as dag:

    # =====================================================
    # 3. BRONZE INGESTION TASK
    # =====================================================

    bronze_ingestion = BashOperator(
        task_id="bronze_ingestion",

        bash_command=(
            "uv run python "
            "-m northstar.ingestion.bronze"
        ),

        cwd=str(PROJECT_ROOT),
    )


    # =====================================================
    # 4. SILVER ORDERS TASK
    # =====================================================

    silver_orders = BashOperator(
        task_id="silver_orders",

        bash_command=(
            "uv run python "
            "-m northstar.transformations.silver_orders"
        ),

        cwd=str(PROJECT_ROOT),
    )


    # =====================================================
    # 5. SILVER PRODUCTS TASK
    # =====================================================

    silver_products = BashOperator(
        task_id="silver_products",

        bash_command=(
            "uv run python "
            "-m northstar.transformations.silver_products"
        ),

        cwd=str(PROJECT_ROOT),
    )


    # =====================================================
    # 6. SILVER INVENTORY TASK
    # =====================================================

    silver_inventory = BashOperator(
        task_id="silver_inventory",

        bash_command=(
            "uv run python "
            "-m northstar.transformations.silver_inventory"
        ),

        cwd=str(PROJECT_ROOT),
    )


    # =====================================================
    # 7. GOLD TASK
    # =====================================================

    gold_daily_product_performance = BashOperator(
        task_id="gold_daily_product_performance",

        bash_command=(
            "uv run python "
            "-m northstar.transformations."
            "gold_daily_product_performance"
        ),

        cwd=str(PROJECT_ROOT),
    )


    # =====================================================
    # 8. DEFINE DEPENDENCIES
    # =====================================================

    bronze_ingestion >> [
        silver_orders,
        silver_products,
        silver_inventory,
    ]

    [
        silver_orders,
        silver_products,
        silver_inventory,
    ] >> gold_daily_product_performance