from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)


# =========================================================
# 1. PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

BRONZE_PRODUCTS = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "bronze"
    / "products"
    / "products.json"
)

SILVER_PRODUCTS = (
    PROJECT_ROOT
    / "data"
    / "lake"
    / "silver"
    / "products"
)


# =========================================================
# 2. PRODUCTS SCHEMA
# =========================================================

PRODUCTS_SCHEMA = StructType(
    [
        StructField(
            "product_id",
            StringType(),
            nullable=False,
        ),
        StructField(
            "product_name",
            StringType(),
            nullable=False,
        ),
        StructField(
            "category",
            StringType(),
            nullable=False,
        ),
        StructField(
            "brand",
            StringType(),
            nullable=True,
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
        .appName("northstar-silver-products")
        .getOrCreate()
    )


# =========================================================
# 4. READ BRONZE PRODUCTS
# =========================================================

def read_bronze_products(
    spark: SparkSession,
) -> DataFrame:
    """
    Read the Bronze Products JSON source.
    """

    return (
        spark.read
        .option("multiLine", True)
        .schema(PRODUCTS_SCHEMA)
        .json(str(BRONZE_PRODUCTS))
    )


# =========================================================
# 5. VALIDATE BRONZE PRODUCTS
# =========================================================

def validate_products(
    products: DataFrame,
) -> None:
    """
    Validate Bronze Products against the NORTHSTAR
    Products data contract.
    """

    print("\nValidating Bronze Products...")

    # -----------------------------------------------------
    # Required fields
    # -----------------------------------------------------

    required_fields = [
        "product_id",
        "product_name",
        "category",
    ]

    for field in required_fields:
        invalid_count = (
            products
            .filter(
                F.col(field).isNull()
                | (F.trim(F.col(field)) == "")
            )
            .count()
        )

        if invalid_count > 0:
            raise ValueError(
                f"Contract violation: {field} contains "
                f"{invalid_count} NULL or blank value(s)."
            )

    # -----------------------------------------------------
    # product_id must be unique
    # -----------------------------------------------------

    duplicate_product_ids = (
        products
        .groupBy("product_id")
        .count()
        .filter(
            F.col("count") > 1
        )
    )

    duplicate_count = (
        duplicate_product_ids.count()
    )

    if duplicate_count > 0:
        print(
            "\nDuplicate product IDs:"
        )

        duplicate_product_ids.show(
            truncate=False
        )

        raise ValueError(
            f"Contract violation: found "
            f"{duplicate_count} duplicate "
            f"product_id value(s)."
        )

    print(
        "✅ Bronze Products passed contract validation."
    )


# =========================================================
# 6. TRANSFORM BRONZE -> SILVER
# =========================================================

def transform_products(
    products: DataFrame,
) -> DataFrame:
    """
    Transform validated Bronze Products into the
    trusted Silver Products shape.
    """

    return (
        products

        # ---------------------------------------------
        # Standardize identifiers and text
        # ---------------------------------------------

        .withColumn(
            "product_id",
            F.trim(
                F.col("product_id")
            ),
        )

        .withColumn(
            "product_name",
            F.trim(
                F.col("product_name")
            ),
        )

        .withColumn(
            "category",
            F.trim(
                F.col("category")
            ),
        )

        .withColumn(
            "brand",
            F.trim(
                F.col("brand")
            ),
        )

        # ---------------------------------------------
        # Intentional Silver column order
        # ---------------------------------------------

        .select(
            "product_id",
            "product_name",
            "category",
            "brand",
        )
    )


# =========================================================
# 7. WRITE SILVER PRODUCTS
# =========================================================

def write_silver_products(
    products: DataFrame,
) -> None:
    """
    Persist trusted Silver Products as Parquet.
    """

    (
        products.write
        .mode("overwrite")
        .parquet(
            str(SILVER_PRODUCTS)
        )
    )

    print(
        "\n✅ Silver Products written to:"
    )

    print(
        SILVER_PRODUCTS
    )


# =========================================================
# 8. MAIN PROGRAM
# =========================================================

def main() -> None:
    """
    Execute the complete Bronze -> Silver Products job.
    """

    spark = create_spark()

    spark.sparkContext.setLogLevel(
        "ERROR"
    )

    try:

        # ---------------------------------------------
        # READ
        # ---------------------------------------------

        bronze_products = (
            read_bronze_products(
                spark
            )
        )

        print(
            f"\nBronze Products rows: "
            f"{bronze_products.count()}"
        )

        # ---------------------------------------------
        # VALIDATE
        # ---------------------------------------------

        validate_products(
            bronze_products
        )

        # ---------------------------------------------
        # TRANSFORM
        # ---------------------------------------------

        silver_products = (
            transform_products(
                bronze_products
            )
        )

        # ---------------------------------------------
        # INSPECT
        # ---------------------------------------------

        print(
            "\nNORTHSTAR Silver Products schema:"
        )

        silver_products.printSchema()

        print(
            "\nNORTHSTAR Silver Products:"
        )

        silver_products.show(
            truncate=False
        )

        print(
            f"\nSilver Products rows: "
            f"{silver_products.count()}"
        )

        # ---------------------------------------------
        # WRITE
        # ---------------------------------------------

        write_silver_products(
            silver_products
        )

    finally:

        spark.stop()


# =========================================================
# 9. ENTRY POINT
# =========================================================

if __name__ == "__main__":
    main()