# NORTHSTAR Medallion Design

## Purpose

NORTHSTAR organizes analytical data into three maturity stages:

Bronze -> Silver -> Gold

Medallion defines the stages through which data matures.

It does not perform transformations.

AWS Glue Jobs running PySpark will later provide the transformation
compute that moves data between these stages.

---

## Bronze

Bronze preserves source-oriented data as close as practical to the
representation received from upstream systems.

### Orders

Source format: CSV

Grain:

One row per order line.

Logical S3 location:

s3://northstar-data/bronze/orders/business_date=YYYY-MM-DD/

### Products

Source format: JSON

Grain:

One object per product.

Logical S3 location:

s3://northstar-data/bronze/products/ingestion_date=YYYY-MM-DD/

### Inventory

Source format: JSON

Grain:

One product, warehouse, and captured snapshot per row.

Logical S3 location:

s3://northstar-data/bronze/inventory/snapshot_date=YYYY-MM-DD/

---

## Silver

Silver contains validated, typed, deduplicated, and standardized
business entities.

Silver datasets are stored in Parquet format.

### Silver Orders

Grain:

One row per trusted order line.

Primary fields:

- order_id
- line_number
- order_timestamp
- business_date
- product_id
- quantity
- unit_price
- status
- line_revenue

### Silver Products

Grain:

One row per trusted product.

Primary fields:

- product_id
- product_name
- category
- brand

### Silver Inventory

Grain:

One row per trusted product, warehouse, and snapshot.

Primary fields:

- snapshot_timestamp
- snapshot_date
- product_id
- warehouse_id
- available_quantity
- reserved_quantity

---

## Gold

Gold contains business-ready analytical models.

The primary model for NORTHSTAR-REQ-001 is:

gold_daily_product_performance

Grain:

One product per business day.

Primary fields:

- business_date
- product_id
- product_name
- category
- units_sold
- daily_revenue
- available_quantity
- previous_day_revenue
- revenue_change
- revenue_change_pct
- availability_status

Gold data is stored in Parquet format and is intended for consumption
through SQL and BI tools.

---

## Mental Model

Bronze:

What did the source give us?

Silver:

What trusted business entities do we have?

Gold:

What business-ready answer do we need?

Transformation engine:

AWS Glue / PySpark performs the work required to move data between
Bronze, Silver, and Gold.

Orchestration:

AWS Step Functions will later determine when these transformations run
and in what dependency order.
