from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


# =========================================================
# 1. PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

SILVER_ORDERS = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "silver"
    / "orders"
)

SILVER_PRODUCTS = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "silver"
    / "products"
)

SILVER_INVENTORY = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "silver"
    / "inventory"
)

GOLD_DAILY_PRODUCT_PERFORMANCE = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "gold"
    / "daily_product_performance"
)


# =========================================================
# 2. CREATE SPARK SESSION
# =========================================================

def create_spark() -> SparkSession:
    """
    Create the local Spark session used by NORTHSTAR.
    """

    return (
        SparkSession.builder
        .master("local[*]")
        .appName(
            "northstar-gold-daily-product-performance"
        )
        .getOrCreate()
    )


# =========================================================
# 3. READ SILVER DATASETS
# =========================================================

def read_silver_orders(
    spark: SparkSession,
) -> DataFrame:
    return spark.read.parquet(
        str(SILVER_ORDERS)
    )


def read_silver_products(
    spark: SparkSession,
) -> DataFrame:
    return spark.read.parquet(
        str(SILVER_PRODUCTS)
    )


def read_silver_inventory(
    spark: SparkSession,
) -> DataFrame:
    return spark.read.parquet(
        str(SILVER_INVENTORY)
    )


# =========================================================
# 4. AGGREGATE DAILY SALES
# =========================================================

def build_daily_sales(
    orders: DataFrame,
) -> DataFrame:
    """
    Convert trusted order-line data into daily
    product-level sales metrics.

    Gold revenue uses COMPLETED orders only.
    """

    return (
        orders

        # ---------------------------------------------
        # Revenue metric rule:
        # only completed orders count as revenue
        # ---------------------------------------------

        .filter(
            F.col("status") == "COMPLETED"
        )

        # ---------------------------------------------
        # Change grain:
        #
        # from one order line
        #
        # to one product per business day
        # ---------------------------------------------

        .groupBy(
            "business_date",
            "product_id",
        )

        .agg(
            F.sum(
                F.col("quantity")
            ).alias("units_sold"),

            F.sum(
                F.col("line_revenue")
            )
            .cast("decimal(14,2)")
            .alias("daily_revenue"),
        )
    )


# =========================================================
# 5. PREPARE DAILY INVENTORY
# =========================================================

def build_daily_inventory(
    inventory: DataFrame,
) -> DataFrame:
    """
    Produce product-level daily inventory.

    NORTHSTAR currently has one daily inventory snapshot
    per product and warehouse.

    Quantities are summed across warehouses so the Gold
    grain remains one product per business day.
    """

    return (
        inventory

        .groupBy(
            F.col(
                "snapshot_date"
            ).alias(
                "business_date"
            ),
            "product_id",
        )

        .agg(
            F.sum(
                F.col("available_quantity")
            ).alias(
                "available_quantity"
            ),

            F.sum(
                F.col("reserved_quantity")
            ).alias(
                "reserved_quantity"
            ),
        )
    )


# =========================================================
# 6. BUILD GOLD DATASET
# =========================================================

def build_gold(
    daily_sales: DataFrame,
    products: DataFrame,
    daily_inventory: DataFrame,
) -> DataFrame:
    """
    Join Sales, Products, and Inventory into the
    business-ready Gold model.
    """

    # -----------------------------------------------------
    # Revenue comparison window
    #
    # For each product:
    # order rows by business_date.
    # -----------------------------------------------------

    revenue_window = (
        Window
        .partitionBy(
            "product_id"
        )
        .orderBy(
            "business_date"
        )
    )

    gold = (
        daily_sales

        # ---------------------------------------------
        # Enrich sales with product information
        # ---------------------------------------------

        .join(
            products,
            on="product_id",
            how="left",
        )

        # ---------------------------------------------
        # Add daily inventory availability
        # ---------------------------------------------

        .join(
            daily_inventory,
            on=[
                "business_date",
                "product_id",
            ],
            how="left",
        )

        # ---------------------------------------------
        # Previous day's revenue
        # ---------------------------------------------

        .withColumn(
            "previous_day_revenue",
            F.lag(
                F.col("daily_revenue")
            ).over(
                revenue_window
            ),
        )

        # ---------------------------------------------
        # Absolute revenue change
        # ---------------------------------------------

        .withColumn(
            "revenue_change",
            (
                F.col("daily_revenue")
                - F.col(
                    "previous_day_revenue"
                )
            ).cast(
                "decimal(14,2)"
            ),
        )

        # ---------------------------------------------
        # Percentage revenue change
        # ---------------------------------------------

        .withColumn(
            "revenue_change_pct",
            F.when(
                F.col(
                    "previous_day_revenue"
                ).isNull(),
                F.lit(None),
            )
            .when(
                F.col(
                    "previous_day_revenue"
                ) == 0,
                F.lit(None),
            )
            .otherwise(
                F.round(
                    (
                        (
                            F.col(
                                "daily_revenue"
                            )
                            - F.col(
                                "previous_day_revenue"
                            )
                        )
                        / F.col(
                            "previous_day_revenue"
                        )
                    )
                    * 100,
                    2,
                )
            ),
        )

        # ---------------------------------------------
        # Availability classification
        # ---------------------------------------------

        .withColumn(
            "availability_status",
            F.when(
                F.col(
                    "available_quantity"
                ) == 0,
                F.lit("OUT_OF_STOCK"),
            )
            .when(
                F.col(
                    "available_quantity"
                ) <= 10,
                F.lit("LOW_STOCK"),
            )
            .otherwise(
                F.lit("AVAILABLE")
            ),
        )

        # ---------------------------------------------
        # Intentional Gold column order
        # ---------------------------------------------

        .select(
            "business_date",
            "product_id",
            "product_name",
            "category",
            "brand",
            "units_sold",
            "daily_revenue",
            "available_quantity",
            "reserved_quantity",
            "previous_day_revenue",
            "revenue_change",
            "revenue_change_pct",
            "availability_status",
        )
    )

    return gold


# =========================================================
# 7. VALIDATE GOLD GRAIN
# =========================================================

def validate_gold(
    gold: DataFrame,
) -> None:
    """
    Verify that Gold contains at most one row per
    product per business day.
    """

    duplicate_keys = (
        gold
        .groupBy(
            "business_date",
            "product_id",
        )
        .count()
        .filter(
            F.col("count") > 1
        )
    )

    duplicate_count = (
        duplicate_keys.count()
    )

    if duplicate_count > 0:
        print(
            "\nDuplicate Gold business keys:"
        )

        duplicate_keys.show(
            truncate=False
        )

        raise ValueError(
            f"Gold grain violation: found "
            f"{duplicate_count} duplicate "
            "(business_date, product_id) key(s)."
        )

    print(
        "✅ Gold grain validated: "
        "one product per business day."
    )


# =========================================================
# 8. WRITE GOLD
# =========================================================

def write_gold(
    gold: DataFrame,
) -> None:
    """
    Persist Gold daily product performance as
    partitioned Parquet.
    """

    (
        gold.write
        .mode("overwrite")
        .partitionBy(
            "business_date"
        )
        .parquet(
            str(
                GOLD_DAILY_PRODUCT_PERFORMANCE
            )
        )
    )

    print(
        "\n✅ Gold daily_product_performance "
        "written to:"
    )

    print(
        GOLD_DAILY_PRODUCT_PERFORMANCE
    )


# =========================================================
# 9. MAIN PROGRAM
# =========================================================

def main() -> None:
    """
    Execute the complete Silver -> Gold job.
    """

    spark = create_spark()

    spark.sparkContext.setLogLevel(
        "ERROR"
    )

    try:

        # ---------------------------------------------
        # READ SILVER
        # ---------------------------------------------

        orders = read_silver_orders(
            spark
        )

        products = read_silver_products(
            spark
        )

        inventory = read_silver_inventory(
            spark
        )

        print(
            f"\nSilver Orders rows: "
            f"{orders.count()}"
        )

        print(
            f"Silver Products rows: "
            f"{products.count()}"
        )

        print(
            f"Silver Inventory rows: "
            f"{inventory.count()}"
        )

        # ---------------------------------------------
        # AGGREGATE SALES
        # ---------------------------------------------

        daily_sales = build_daily_sales(
            orders
        )

        # ---------------------------------------------
        # AGGREGATE INVENTORY
        # ---------------------------------------------

        daily_inventory = (
            build_daily_inventory(
                inventory
            )
        )

        # ---------------------------------------------
        # JOIN INTO GOLD
        # ---------------------------------------------

        gold = build_gold(
            daily_sales,
            products,
            daily_inventory,
        )

        # ---------------------------------------------
        # VALIDATE GOLD GRAIN
        # ---------------------------------------------

        validate_gold(
            gold
        )

        # ---------------------------------------------
        # INSPECT
        # ---------------------------------------------

        print(
            "\nNORTHSTAR Gold "
            "daily_product_performance schema:"
        )

        gold.printSchema()

        print(
            "\nNORTHSTAR Gold "
            "daily_product_performance:"
        )

        gold.orderBy(
            "business_date",
            "product_id",
        ).show(
            100,
            truncate=False,
        )

        print(
            f"\nGold rows: "
            f"{gold.count()}"
        )

        # ---------------------------------------------
        # WRITE
        # ---------------------------------------------

        write_gold(
            gold
        )

    finally:

        spark.stop()


# =========================================================
# 10. ENTRY POINT
# =========================================================

if __name__ == "__main__":
    main()