from pathlib import Path
import shutil


PROJECT_ROOT = Path(__file__).resolve().parents[3]

MOCK_ROOT = PROJECT_ROOT / "data" / "mock"
BRONZE_ROOT = PROJECT_ROOT / "data" / "lake" / "bronze"


def copy_file(source: Path, destination: Path) -> None:
    """
    Copy a source file into NORTHSTAR Bronze storage.

    Bronze preserves the source representation rather than
    applying business transformations.
    """
    destination.parent.mkdir(parents=True, exist_ok=True)

    shutil.copy2(source, destination)

    print(f"LANDED: {source} -> {destination}")


def ingest_orders() -> None:
    """
    Land daily order CSV files into Bronze.

    Source grain:
        one row per order line
    """

    source_directory = MOCK_ROOT / "orders"

    for source_file in sorted(source_directory.glob("orders_*.csv")):
        business_date = source_file.stem.replace("orders_", "")

        destination = (
            BRONZE_ROOT
            / "orders"
            / f"business_date={business_date}"
            / source_file.name
        )

        copy_file(source_file, destination)


def ingest_products() -> None:
    """
    Land the Products API mock response into Bronze.

    Source grain:
        one object per product
    """

    source_file = MOCK_ROOT / "products" / "products.json"

    destination = (
        BRONZE_ROOT
        / "products"
        / "products.json"
    )

    copy_file(source_file, destination)


def ingest_inventory() -> None:
    """
    Land inventory snapshots into Bronze.

    Source grain:
        one product
        + one warehouse
        + one captured moment
    """

    source_directory = MOCK_ROOT / "inventory"

    for source_file in sorted(source_directory.glob("inventory_*.json")):
        snapshot_date = source_file.stem.replace("inventory_", "")

        destination = (
            BRONZE_ROOT
            / "inventory"
            / f"snapshot_date={snapshot_date}"
            / source_file.name
        )

        copy_file(source_file, destination)


def main() -> None:
    print("NORTHSTAR Bronze ingestion starting...")

    ingest_orders()
    ingest_products()
    ingest_inventory()

    print("NORTHSTAR Bronze ingestion complete.")


if __name__ == "__main__":
    main()