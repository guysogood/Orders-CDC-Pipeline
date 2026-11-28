# ADR-003: Prices live in the fact, not the product dimension

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

A product's price changes over time, and discounts vary per line. Revenue must reflect what the customer actually paid.

## Options

| Option | Problem |
|---|---|
| `price` on `dim_product` (SCD1) | Past revenue changes every time the price changes |
| `price` on `dim_product` (SCD2) | Correct only if every price change is captured as a version. A new version for every promotion bloats the dimension, and discounts per line still can't be represented |
| **`unit_price` and `discount_amount` on `fact_order_items`** | The price agreed at the time of sale is recorded with the sale |

## Decision

Store `unit_price`, `discount_amount`, `gross_amount` and `net_amount` on `fact_order_items`. `dim_product` describes the product, not what it was sold for.

## Consequences

- Revenue is stable and auditable: it never changes when a product's price changes later.
- "Current list price" is not in the model. If it is needed later, add it to `dim_product` as an SCD1 attribute, clearly named `current_list_price`.
- `unit_price` is non-additive. Average price = `SUM(gross_amount) / SUM(quantity)`.
