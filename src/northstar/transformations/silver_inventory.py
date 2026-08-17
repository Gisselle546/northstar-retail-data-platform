from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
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

BRONZE_INVENTORY = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "bronze"
    / "inventory"
)

SILVER_INVENTORY = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "silver"
    / "inventory"
)


# =========================================================
# 2. INVENTORY SCHEMA
# =========================================================

INVENTORY_SCHEMA = StructType(
    [
        StructField(
            "snapshot_timestamp",
            TimestampType(),
            nullable=False,
        ),
        StructField(
            "product_id",
            StringType(),
            nullable=False,
        ),
        StructField(
            "warehouse_id",
            StringType(),
            nullable=False,
        ),
        StructField(
            "available_quantity",
            IntegerType(),
            nullable=False,
        ),
        StructField(
            "reserved_quantity",
            IntegerType(),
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
        .appName("northstar-silver-inventory")
        .getOrCreate()
    )


# =========================================================
# 4. READ BRONZE INVENTORY
# =========================================================

def read_bronze_inventory(
    spark: SparkSession,
) -> DataFrame:
    """
    Read Bronze Inventory JSON snapshots.

    Spark discovers snapshot_date from partition
    directories such as:

    snapshot_date=2026-08-15/
    """

    return (
        spark.read
        .option("multiLine", True)
        .schema(INVENTORY_SCHEMA)
        .json(str(BRONZE_INVENTORY))
    )


# =========================================================
# 5. VALIDATE BRONZE INVENTORY
# =========================================================

def validate_inventory(
    inventory: DataFrame,
) -> None:
    """
    Validate Bronze Inventory against the NORTHSTAR
    Inventory data contract.
    """

    print("\nValidating Bronze Inventory...")

    # -----------------------------------------------------
    # Required fields
    # -----------------------------------------------------

    required_fields = [
        "snapshot_timestamp",
        "product_id",
        "warehouse_id",
        "available_quantity",
        "reserved_quantity",
    ]

    for field in required_fields:
        invalid_count = (
            inventory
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
    # IDs cannot be blank
    # -----------------------------------------------------

    blank_product_ids = (
        inventory
        .filter(
            F.trim(F.col("product_id")) == ""
        )
        .count()
    )

    if blank_product_ids > 0:
        raise ValueError(
            "Contract violation: product_id "
            "cannot be blank."
        )

    blank_warehouse_ids = (
        inventory
        .filter(
            F.trim(F.col("warehouse_id")) == ""
        )
        .count()
    )

    if blank_warehouse_ids > 0:
        raise ValueError(
            "Contract violation: warehouse_id "
            "cannot be blank."
        )

    # -----------------------------------------------------
    # Quantities cannot be negative
    # -----------------------------------------------------

    invalid_available = (
        inventory
        .filter(
            F.col("available_quantity") < 0
        )
        .count()
    )

    if invalid_available > 0:
        raise ValueError(
            "Contract violation: "
            "available_quantity must be >= 0."
        )

    invalid_reserved = (
        inventory
        .filter(
            F.col("reserved_quantity") < 0
        )
        .count()
    )

    if invalid_reserved > 0:
        raise ValueError(
            "Contract violation: "
            "reserved_quantity must be >= 0."
        )

    # -----------------------------------------------------
    # Composite business-key uniqueness
    #
    # snapshot_timestamp
    # + product_id
    # + warehouse_id
    # -----------------------------------------------------

    duplicate_keys = (
        inventory
        .groupBy(
            "snapshot_timestamp",
            "product_id",
            "warehouse_id",
        )
        .count()
        .filter(
            F.col("count") > 1
        )
    )

    duplicate_count = duplicate_keys.count()

    if duplicate_count > 0:
        print(
            "\nDuplicate Inventory business keys:"
        )

        duplicate_keys.show(
            truncate=False
        )

        raise ValueError(
            f"Contract violation: found "
            f"{duplicate_count} duplicate "
            "Inventory business key(s)."
        )

    # -----------------------------------------------------
    # snapshot_date folder must agree with timestamp
    # -----------------------------------------------------

    date_mismatches = (
        inventory
        .filter(
            F.col("snapshot_date")
            != F.to_date(
                F.col("snapshot_timestamp")
            )
        )
        .count()
    )

    if date_mismatches > 0:
        raise ValueError(
            f"Contract violation: found "
            f"{date_mismatches} row(s) whose "
            "snapshot_date does not match "
            "snapshot_timestamp."
        )

    print(
        "✅ Bronze Inventory passed contract validation."
    )


# =========================================================
# 6. TRANSFORM BRONZE -> SILVER
# =========================================================

def transform_inventory(
    inventory: DataFrame,
) -> DataFrame:
    """
    Transform validated Bronze Inventory into the
    trusted Silver Inventory shape.
    """

    return (
        inventory

        # ---------------------------------------------
        # Standardize identifiers
        # ---------------------------------------------

        .withColumn(
            "product_id",
            F.trim(
                F.col("product_id")
            ),
        )

        .withColumn(
            "warehouse_id",
            F.upper(
                F.trim(
                    F.col("warehouse_id")
                )
            ),
        )

        # ---------------------------------------------
        # Intentional Silver column order
        # ---------------------------------------------

        .select(
            "snapshot_timestamp",
            "snapshot_date",
            "product_id",
            "warehouse_id",
            "available_quantity",
            "reserved_quantity",
        )
    )


# =========================================================
# 7. WRITE SILVER INVENTORY
# =========================================================

def write_silver_inventory(
    inventory: DataFrame,
) -> None:
    """
    Persist trusted Silver Inventory as partitioned
    Parquet.
    """

    (
        inventory.write
        .mode("overwrite")
        .partitionBy(
            "snapshot_date"
        )
        .parquet(
            str(SILVER_INVENTORY)
        )
    )

    print(
        "\n✅ Silver Inventory written to:"
    )

    print(
        SILVER_INVENTORY
    )


# =========================================================
# 8. MAIN PROGRAM
# =========================================================

def main() -> None:
    """
    Execute the complete Bronze -> Silver Inventory job.
    """

    spark = create_spark()

    spark.sparkContext.setLogLevel(
        "ERROR"
    )

    try:

        # ---------------------------------------------
        # READ
        # ---------------------------------------------

        bronze_inventory = (
            read_bronze_inventory(
                spark
            )
        )

        print(
            f"\nBronze Inventory rows: "
            f"{bronze_inventory.count()}"
        )

        # ---------------------------------------------
        # VALIDATE
        # ---------------------------------------------

        validate_inventory(
            bronze_inventory
        )

        # ---------------------------------------------
        # TRANSFORM
        # ---------------------------------------------

        silver_inventory = (
            transform_inventory(
                bronze_inventory
            )
        )

        # ---------------------------------------------
        # INSPECT
        # ---------------------------------------------

        print(
            "\nNORTHSTAR Silver Inventory schema:"
        )

        silver_inventory.printSchema()

        print(
            "\nNORTHSTAR Silver Inventory:"
        )

        silver_inventory.orderBy(
            "snapshot_date",
            "product_id",
            "warehouse_id",
        ).show(
            truncate=False
        )

        print(
            f"\nSilver Inventory rows: "
            f"{silver_inventory.count()}"
        )

        # ---------------------------------------------
        # WRITE
        # ---------------------------------------------

        write_silver_inventory(
            silver_inventory
        )

    finally:

        spark.stop()


# =========================================================
# 9. ENTRY POINT
# =========================================================

if __name__ == "__main__":
    main()