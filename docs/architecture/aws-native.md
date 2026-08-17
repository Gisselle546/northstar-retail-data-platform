# NORTHSTAR AWS-Native Architecture

## Architecture Mapping

NORTHSTAR maps its logical data platform responsibilities onto AWS as follows.

| Responsibility | AWS Service |
|---|---|
| Object/data-lake storage | Amazon S3 |
| Transformation compute | AWS Glue Jobs / PySpark |
| Metadata catalog | AWS Glue Data Catalog |
| SQL query layer | Amazon Athena |
| Workflow orchestration | AWS Step Functions |

## Data Flow

Orders CSV, Product API responses, and Inventory API snapshots are ingested
into Amazon S3.

Amazon S3 provides the physical storage layer for NORTHSTAR.

The analytical data lifecycle follows the Medallion pattern:

Source -> Bronze -> Silver -> Gold

Bronze preserves source-oriented data.

Silver contains validated, cleaned, standardized business entities.

Gold contains business-ready analytical models.

The primary Gold model for NORTHSTAR-REQ-001 is:

daily_product_performance

Its grain is:

one product per business day

AWS Glue Jobs provide transformation compute.

PySpark transformation code performs parsing, validation,
standardization, deduplication, joins, calculations, and aggregation.

The AWS Glue Data Catalog stores metadata describing NORTHSTAR datasets,
including their schemas and Amazon S3 locations.

Amazon Athena provides the SQL query layer over data stored in Amazon S3.

AWS Step Functions orchestrates pipeline execution by controlling when
individual processing steps run and in what order.

## Mental Model

S3:
Data plane.
Stores the actual data.

Glue Data Catalog:
Metadata plane.
Describes the data.

Glue Jobs:
Compute plane.
Executes transformations.

Athena:
Query/serving compute.
Runs SQL against analytical data.

Step Functions:
Orchestration/control.
Coordinates execution order and dependencies.
