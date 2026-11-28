# Source ERD (OLTP, 3NF)

This is the operational model of the simulated e-commerce database. The generator produces change events for these six tables, and silver mirrors them as near-3NF entity tables.

```mermaid
erDiagram
    customers ||--o{ orders : places
    orders ||--|{ order_items : contains
    products ||--o{ order_items : "appears in"
    categories ||--o{ products : classifies
    categories |o--o{ categories : "parent of"
    orders ||--o{ payments : "paid by"

    customers {
        bigint customer_id PK
        string name
        string email "PII"
        string phone "PII"
        string city
        string country
        string loyalty_tier "added mid-run (schema drift)"
        timestamp updated_at
    }
    categories {
        int category_id PK
        string name
        int parent_category_id FK "nullable, self-reference"
    }
    products {
        bigint product_id PK
        string name
        string brand
        int category_id FK
        boolean is_active
    }
    orders {
        bigint order_id PK
        bigint customer_id FK
        string status "placed, paid, shipped, delivered, cancelled"
        timestamp order_ts
        string currency
    }
    order_items {
        bigint order_item_id PK
        bigint order_id FK
        bigint product_id FK
        int quantity
        decimal unit_price "price at time of sale"
        decimal discount_amount
    }
    payments {
        bigint payment_id PK
        bigint order_id FK
        string method "credit_card, promptpay, ..."
        decimal amount
        string status "success, failed"
        timestamp paid_ts
    }
```

## Relationships and cardinality

| Parent | Child | Cardinality | Notes |
|---|---|---|---|
| customers | orders | 1 : 0..N | A customer may have no orders yet |
| orders | order_items | 1 : 1..N | Every order has at least one line |
| products | order_items | 1 : 0..N | |
| categories | products | 1 : 0..N | |
| categories | categories | 0..1 : 0..N | Two-level hierarchy (`parent_category_id` NULL = top level) |
| orders | payments | 1 : 0..N | Several attempts are possible (failed, then successful) |

## Why this is 3NF

- Each non-key attribute depends on the key, the whole key, and nothing but the key.
- The category name lives only in `categories`, not repeated on `products`.
- The customer's city lives only in `customers`, not on `orders`.
- `unit_price` sits on `order_items` rather than `products`. This is not a normal-form violation. It is a **different fact**: the price agreed for that line at the time of sale. `products` has no current-price column in this model.

## Status lifecycle (`orders.status`)

```mermaid
stateDiagram-v2
    [*] --> placed
    placed --> paid
    placed --> cancelled
    paid --> shipped
    paid --> cancelled
    shipped --> delivered
    delivered --> [*]
    cancelled --> [*]
```

The terminal statuses are `delivered` and `cancelled` (`dim_order_status.is_terminal = true`).
