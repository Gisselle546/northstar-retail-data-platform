from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# =========================================================
# 1. PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

BRONZE_ORDERS = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "bronze"
    / "orders"
)

SILVER_ORDERS = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "silver"
    / "orders"
)


# =========================================================
# 2. BRONZE ORDERS SCHEMA
# =========================================================

ORDERS_SCHEMA = StructType(
    [
        StructField(
            "order_id",
            StringType(),
            nullable=False,
        ),
        StructField(
            "line_number",
            IntegerType(),
            nullable=False,
        ),
        StructField(
            "order_timestamp",
            TimestampType(),
            nullable=False,
        ),
        StructField(
            "product_id",
            StringType(),
            nullable=False,
        ),
        StructField(
            "quantity",
            IntegerType(),
            nullable=False,
        ),
        StructField(
            "unit_price",
            DecimalType(10, 2),
            nullable=False,
        ),
        StructField(
            "status",
            StringType(),
            nullable=False,
        ),
    ]
)


# =========================================================
# 3. CREATE SPARK SESSION
# =========================================================

def create_spark() -> SparkSession:
    """
    Create the local Spark session used by NORTHSTAR.
    """

    return (
        SparkSession.builder
        .master("local[*]")
        .appName("northstar-silver-orders")
        .getOrCreate()
    )


# =========================================================
# 4. READ BRONZE ORDERS
# =========================================================

def read_bronze_orders(
    spark: SparkSession,
) -> DataFrame:
    """
    Read the Bronze Orders CSV files.

    Spark automatically discovers business_date from
    directories such as:

    business_date=2026-08-15/
    """

    return (
        spark.read
        .option("header", True)
        .schema(ORDERS_SCHEMA)
        .csv(str(BRONZE_ORDERS))
    )


# =========================================================
# 5. VALIDATE BRONZE ORDERS
# =========================================================

def validate_orders(
    orders: DataFrame,
) -> None:
    """
    Validate Bronze Orders against the NORTHSTAR
    Orders data contract.

    Raises ValueError when a contract violation is found.
    """

    print("\nValidating Bronze Orders...")

    # -----------------------------------------------------
    # Required fields
    # -----------------------------------------------------

    required_fields = [
        "order_id",
        "line_number",
        "order_timestamp",
        "product_id",
        "quantity",
        "unit_price",
        "status",
    ]

    for field in required_fields:
        invalid_count = (
            orders
            .filter(
                F.col(field).isNull()
            )
            .count()
        )

        if invalid_count > 0:
            raise ValueError(
                f"Contract violation: {field} contains "
                f"{invalid_count} NULL value(s)."
            )

    # -----------------------------------------------------
    # line_number must be >= 1
    # -----------------------------------------------------

    invalid_line_numbers = (
        orders
        .filter(
            F.col("line_number") < 1
        )
        .count()
    )

    if invalid_line_numbers > 0:
        raise ValueError(
            "Contract violation: "
            "line_number must be >= 1."
        )

    # -----------------------------------------------------
    # quantity must be >= 1
    # -----------------------------------------------------

    invalid_quantities = (
        orders
        .filter(
            F.col("quantity") < 1
        )
        .count()
    )

    if invalid_quantities > 0:
        raise ValueError(
            "Contract violation: "
            "quantity must be >= 1."
        )

    # -----------------------------------------------------
    # unit_price must be >= 0
    # -----------------------------------------------------

    invalid_prices = (
        orders
        .filter(
            F.col("unit_price") < 0
        )
        .count()
    )

    if invalid_prices > 0:
        raise ValueError(
            "Contract violation: "
            "unit_price must be >= 0."
        )

    # -----------------------------------------------------
    # Allowed order statuses
    # -----------------------------------------------------

    allowed_statuses = [
        "COMPLETED",
        "CANCELLED",
        "PENDING",
    ]

    invalid_statuses = (
        orders
        .filter(
            ~F.upper(
                F.trim(
                    F.col("status")
                )
            ).isin(allowed_statuses)
        )
        .count()
    )

    if invalid_statuses > 0:
        raise ValueError(
            f"Contract violation: found "
            f"{invalid_statuses} invalid "
            f"order status value(s)."
        )

    # -----------------------------------------------------
    # Composite business key:
    # order_id + line_number
    # -----------------------------------------------------

    duplicate_keys = (
        orders
        .groupBy(
            "order_id",
            "line_number",
        )
        .count()
        .filter(
            F.col("count") > 1
        )
    )

    duplicate_count = duplicate_keys.count()

    if duplicate_count > 0:
        print(
            "\nDuplicate business keys:"
        )

        duplicate_keys.show(
            truncate=False
        )

        raise ValueError(
            f"Contract violation: found "
            f"{duplicate_count} duplicate "
            f"(order_id, line_number) key(s)."
        )

    # -----------------------------------------------------
    # Partition business_date must match timestamp date
    # -----------------------------------------------------

    date_mismatches = (
        orders
        .filter(
            F.col("business_date")
            != F.to_date(
                F.col("order_timestamp")
            )
        )
        .count()
    )

    if date_mismatches > 0:
        raise ValueError(
            f"Contract violation: found "
            f"{date_mismatches} row(s) whose "
            f"business_date does not match "
            f"the order timestamp date."
        )

    print(
        "✅ Bronze Orders passed contract validation."
    )


# =========================================================
# 6. TRANSFORM BRONZE -> SILVER
# =========================================================

def transform_orders(
    orders: DataFrame,
) -> DataFrame:
    """
    Transform validated Bronze Orders into the
    trusted Silver Orders shape.
    """

    return (
        orders

        # ---------------------------------------------
        # Standardize identifiers
        # ---------------------------------------------

        .withColumn(
            "order_id",
            F.trim(
                F.col("order_id")
            ),
        )

        .withColumn(
            "product_id",
            F.trim(
                F.col("product_id")
            ),
        )

        # ---------------------------------------------
        # Standardize status
        # ---------------------------------------------

        .withColumn(
            "status",
            F.upper(
                F.trim(
                    F.col("status")
                )
            ),
        )

        # ---------------------------------------------
        # Derive line revenue
        #
        # quantity x unit_price
        # ---------------------------------------------

        .withColumn(
            "line_revenue",
            (
                F.col("quantity")
                * F.col("unit_price")
            ).cast(
                "decimal(12,2)"
            ),
        )

        # ---------------------------------------------
        # Intentional Silver column order
        # ---------------------------------------------

        .select(
            "order_id",
            "line_number",
            "order_timestamp",
            "business_date",
            "product_id",
            "quantity",
            "unit_price",
            "status",
            "line_revenue",
        )
    )


# =========================================================
# 7. WRITE SILVER ORDERS
# =========================================================

def write_silver_orders(
    orders: DataFrame,
) -> None:
    """
    Persist Silver Orders as partitioned Parquet.

    Local output:

    data/lake/silver/orders/
    """

    (
        orders.write
        .mode("overwrite")
        .partitionBy(
            "business_date"
        )
        .parquet(
            str(SILVER_ORDERS)
        )
    )

    print(
        "\n✅ Silver Orders written to:"
    )

    print(
        SILVER_ORDERS
    )


# =========================================================
# 8. MAIN PROGRAM
# =========================================================

def main() -> None:
    """
    Execute the complete Bronze -> Silver Orders job.
    """

    spark = create_spark()

    spark.sparkContext.setLogLevel(
        "ERROR"
    )

    try:

        # ---------------------------------------------
        # READ
        # ---------------------------------------------

        bronze_orders = (
            read_bronze_orders(
                spark
            )
        )

        print(
            f"\nBronze Orders rows: "
            f"{bronze_orders.count()}"
        )

        # ---------------------------------------------
        # VALIDATE
        # ---------------------------------------------

        validate_orders(
            bronze_orders
        )

        # ---------------------------------------------
        # TRANSFORM
        # ---------------------------------------------

        silver_orders = (
            transform_orders(
                bronze_orders
            )
        )

        # ---------------------------------------------
        # INSPECT
        # ---------------------------------------------

        print(
            "\nNORTHSTAR Silver Orders schema:"
        )

        silver_orders.printSchema()

        print(
            "\nNORTHSTAR Silver Orders sample:"
        )

        silver_orders.show(
            truncate=False
        )

        print(
            f"\nSilver Orders rows: "
            f"{silver_orders.count()}"
        )

        # ---------------------------------------------
        # WRITE
        # ---------------------------------------------

        write_silver_orders(
            silver_orders
        )

    finally:

        # Always shut down Spark cleanly.
        spark.stop()


# =========================================================
# 9. ENTRY POINT
# =========================================================

if __name__ == "__main__":
    main()