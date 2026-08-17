# NORTHSTAR Platform Architecture

## Purpose

NORTHSTAR is a portfolio data engineering platform designed to answer
the revenue-performance requirements defined in:

`docs/requirements/revenue-performance.md`

The architecture is intentionally defined independently of any cloud
vendor before implementation technologies are selected.

---

## Source Systems

NORTHSTAR consumes three logical source systems.

### Orders

- Delivery type: Daily CSV
- Grain: One order line
- Business key: `order_id + line_number`
- Purpose: Sales and revenue facts

### Products

- Delivery type: REST API
- Grain: One product
- Business key: `product_id`
- Purpose: Product and category enrichment

### Inventory

- Delivery type: REST API
- Grain: One product, warehouse, and captured snapshot
- Business key:
  `snapshot_timestamp + product_id + warehouse_id`
- Purpose: Product availability analysis

The inventory source exposes current state only, so NORTHSTAR must
capture historical snapshots.

---

## Logical Data Flow

```mermaid
flowchart TD
    A[Orders CSV] --> D[Ingestion]
    B[Products API] --> D
    C[Inventory API] --> D

    D --> E[Raw Persistence]

    E --> F[Contract Validation]

    F -->|Valid| G[Transformation]
    F -->|Invalid| H[Quarantine / Failure]

    G --> I[Business-Ready Data]

    I --> J[SQL / Serving Layer]

    J --> K[BI Dashboard]

    K --> L[Business Decision]
```

---

## Architecture Responsibilities

### Ingestion

The ingestion layer is responsible for:

- Reading daily Orders CSV files
- Retrieving Product API responses
- Retrieving Inventory API responses
- Adding capture metadata where necessary
- Persisting source data without business transformation

### Raw Persistence

Raw persistence preserves the source representation so that data can be:

- audited
- replayed
- reprocessed
- investigated when failures occur

### Contract Validation

Incoming data is checked against the contracts in:

`contracts/`

Validation includes:

- required fields
- data types
- allowed values
- business keys
- uniqueness expectations
- non-null expectations

Invalid records must not silently enter trusted analytical datasets.

### Transformation

Transformation is responsible for:

- parsing
- standardization
- business-rule application
- deduplication
- joins
- calculations
- aggregation

### Business-Ready Data

The primary analytical grain required by NORTHSTAR-REQ-001 is:

**one product per business day**

The business-ready model must support:

- daily revenue
- units sold
- product
- category
- product availability
- revenue comparison

### Serving

The serving layer exposes stable business-ready data to SQL and BI
consumers without requiring them to understand source-system details.

---

## Freshness Requirement

Previous-day results must be available to the business by:

**7:00 AM local business time**

The initial workload is batch-oriented rather than real-time.

---

## Current Technology Status

No cloud vendor or processing technology is selected at this stage.

The logical architecture must remain valid whether implemented using:

- AWS-native services
- Databricks
- Snowflake
- another enterprise data platform

Technology selection occurs after the logical architecture is approved.
