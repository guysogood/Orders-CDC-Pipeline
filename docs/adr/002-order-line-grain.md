# ADR-002: Sales fact at order-line grain

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

Sales could be modelled at order grain (one row per order) or at order-line grain (one row per product on an order).

## Options

| Option | Pros | Cons |
|---|---|---|
| Order grain | Fewer rows, simple order counts | Can't answer revenue by category (Q1): an order holds several products from different categories |
| **Order-line grain** | Answers product and category questions, and rolls up to order level with `GROUP BY order_id` | More rows; counting orders needs `COUNT(DISTINCT order_id)` |

## Decision

Use **order-line grain**, the most atomic grain available. Kimball's rule is that you can always aggregate up but never drill down below the grain you stored.

## Consequences

- Order counts use `COUNT(DISTINCT order_id)`.
- Order-level attributes such as status and milestones do **not** belong on line rows. They live in `fact_order_lifecycle`, keyed by the same degenerate `order_id`.
- Payments are a separate fact. Joining lines to payments directly causes fan-out (see business-questions.md).
