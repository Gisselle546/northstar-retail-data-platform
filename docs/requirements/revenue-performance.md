# Revenue Performance Analysis

## 1. Requirement Metadata

**Requirement ID:** NORTHSTAR-REQ-001  
**Status:** Approved for Development  
**Requester:** VP of Retail Operations  
**Business Area:** Retail Operations  
**Engineering Owner:** Data Engineering  
**Priority:** High

---

## 2. Original Business Request

Leadership has observed inconsistent daily revenue performance across
the retail business.

The business wants to understand which products and product categories
are contributing positively or negatively to daily revenue performance.

Leadership also wants to understand whether poor product performance is
associated with weak customer demand or limited product availability.

---

## 3. Business Problem

Current revenue reporting shows total sales performance, but leadership
does not have sufficient product-level context to explain why revenue
changes.

A decrease in product revenue can have very different business causes.

For example:

- A product may have available inventory but very few sales, suggesting
  weak customer demand.
- A product may have strong sales activity but little or no remaining
  inventory, suggesting that product availability may be constraining
  additional sales.

Without combining revenue performance with product and availability
information, leadership cannot reliably determine which business action
should be taken.

---

## 4. Primary Business Question

Which products and product categories are driving or hurting daily
revenue, and is poor performance associated with low customer demand or
product unavailability?

---

## 5. Business Decisions Supported

The analysis should help Retail Operations determine:

1. Which products are contributing the most revenue.
2. Which products are contributing the least revenue.
3. Which product categories are improving or declining.
4. Which poorly performing products have adequate inventory available.
5. Which products may be experiencing constrained availability.
6. Where inventory or replenishment action may be required.
7. Where pricing, promotion, merchandising, or marketing investigation
   may be more appropriate than additional inventory.

---

## 6. Business Metrics

### Daily Revenue

Daily Revenue represents revenue generated from completed order lines.

For the initial version of NORTHSTAR:

Daily Revenue = SUM(quantity × unit_price)

Cancelled orders are excluded.

Taxes are excluded.

Refund and discount handling are outside the scope of the initial
version and will require separate business rules if introduced later.

### Units Sold

Units Sold = SUM(quantity)

Only completed order lines are included.

### Revenue Contribution

Revenue Contribution measures how much a product or category contributes
to total daily revenue.

Revenue Contribution % =
product_or_category_revenue / total_daily_revenue × 100

### Product Availability

Product Availability represents the quantity of product available for
customer purchase.

The exact source and technical definition of availability will be
confirmed during source discovery.

### Revenue Change

Revenue Change compares a product's or category's revenue with a prior
comparison period.

The initial comparison will support day-over-day analysis.

---

## 7. Required Analysis Dimensions

The business must be able to analyze performance by:

- Date
- Product
- Product category

Additional dimensions may be introduced later only when supported by a
new business requirement.

---

## 8. Required Business Grain

The primary analytical grain is:

**One product per business day.**

Category-level results will be aggregated from product-level results.

---

## 9. Freshness Requirement

The business requires the previous day's completed results to be
available by:

**7:00 AM local business time each morning.**

This is a daily analytical workload.

Real-time reporting is not required for the initial version.

---

## 10. Scope

### In Scope

The initial solution must support:

- Daily revenue
- Units sold
- Product-level performance
- Category-level performance
- Product availability
- Day-over-day revenue comparison
- Identification of products with poor revenue and available inventory
- Identification of products whose availability may be constrained

### Out of Scope

The initial solution will not attempt to provide:

- Revenue forecasting
- Machine-learning demand prediction
- Exact lost-sales estimates
- Customer segmentation
- Recommendation systems
- Promotion effectiveness
- Refund analysis
- Tax analysis
- Supplier optimization
- Real-time streaming analytics

These capabilities require separate business requirements.

---

## 11. Important Analytical Guardrail

The initial analysis may identify associations between revenue
performance and product availability.

It must not claim that inventory levels directly caused a specific
amount of lost revenue unless a future demand-estimation methodology is
formally defined and validated.

For example:

Acceptable:

"Wireless Headphones experienced declining revenue while product
availability was constrained."

Not acceptable:

"Wireless Headphones lost exactly $14,250 because inventory reached
zero."

The second statement requires additional demand modeling that is outside
the scope of this requirement.

---

## 12. Acceptance Criteria

NORTHSTAR-REQ-001 will be considered satisfied when an authorized
business user can:

1. View total revenue for each business day.
2. View units sold for each business day.
3. View daily revenue by product.
4. View daily revenue by product category.
5. Compare product performance between business days.
6. Compare category performance between business days.
7. View product availability alongside product revenue performance.
8. Identify poorly performing products that still have available
   inventory.
9. Identify products whose availability may be constrained.
10. Receive the previous day's results by 7:00 AM.

---

## 13. Assumptions Requiring Validation

The following assumptions must be validated during later discovery:

- A reliable completed-order indicator exists.
- Product identifiers can be related consistently across required
  business systems.
- Product category information is available.
- Product availability information is available.
- The business day and reporting timezone can be determined.
- Historical availability can either be obtained or captured.

These are discovery questions and are not yet technical design
decisions.

---

## 14. Open Questions

The following questions must be resolved before implementation design is
finalized:

1. What system is authoritative for completed orders?
2. What system is authoritative for product information?
3. What system is authoritative for product availability?
4. Can historical product availability be retrieved?
5. Can completed orders change after initial reporting?
6. What timezone defines the business day?
7. Are discounts required in the revenue calculation?
8. How should refunds eventually affect reported revenue?

These questions will be addressed during source discovery.

---

## 15. Approval

**Business Owner:** VP of Retail Operations  
**Engineering Owner:** Data Engineering

**Requirement Status:** Approved for source discovery.

Any material change to the business question, metric definitions, grain,
freshness requirement, or acceptance criteria should be reflected in an
updated version of this requirement.
