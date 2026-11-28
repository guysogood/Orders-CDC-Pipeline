# Gold star schema

Gold has 5 conformed dimensions and 4 facts in `orders_<env>.gold`. Grains are in [grain-declarations.md](grain-declarations.md), and the question-to-table mapping is in [business-questions.md](business-questions.md).

```mermaid
erDiagram
    dim_customer ||--o{ fact_order_items : "customer_key"
    dim_product ||--o{ fact_order_items : "product_key"
    dim_date ||--o{ fact_order_items : "order_date_key"

    dim_customer ||--o{ fact_payments : "customer_key"
    dim_payment_method ||--o{ fact_payments : "payment_method_key"
    dim_date ||--o{ fact_payments : "payment_date_key"

    dim_customer ||--o{ fact_order_lifecycle : "customer_key"
    dim_date ||--o{ fact_order_lifecycle : "placed / paid / shipped / delivered / cancelled"

    dim_date ||--o{ fact_daily_order_backlog : "date_key"
    dim_order_status ||--o{ fact_daily_order_backlog : "status_key"

    dim_customer {
        bigint customer_key PK "surrogate (ADR-006)"
        bigint customer_id "natural / durable key"
        string name "SCD1"
        string email_masked "PII, column mask"
        string phone "PII, SCD1, column mask"
        string city "SCD2"
        string country "SCD2"
        string loyalty_tier "SCD2, 'unknown' before drift"
        timestamp valid_from
        timestamp valid_to "9999-12-31 if current"
        boolean is_current
    }
    dim_product {
        bigint product_key PK
        bigint product_id "natural key"
        string name "SCD1"
        string brand
        string category "SCD1, flattened"
        string parent_category "SCD1, flattened"
        boolean is_active
    }
    dim_date {
        int date_key PK "yyyymmdd"
        date date
        string day_of_week
        int week
        int month
        int quarter
        int year
        boolean is_weekend
    }
    dim_payment_method {
        bigint payment_method_key PK
        string method
        string method_group
    }
    dim_order_status {
        int status_key PK
        string status
        boolean is_terminal
    }
    fact_order_items {
        bigint order_item_id "degenerate, grain key"
        bigint order_id "degenerate"
        bigint customer_key FK
        bigint product_key FK
        int order_date_key FK
        int quantity
        decimal unit_price "non-additive"
        decimal discount_amount
        decimal gross_amount
        decimal net_amount
        boolean is_cancelled
    }
    fact_payments {
        bigint payment_id "degenerate, grain key"
        bigint order_id "degenerate"
        bigint customer_key FK
        bigint payment_method_key FK
        int payment_date_key FK
        decimal amount
        boolean is_successful
    }
    fact_order_lifecycle {
        bigint order_id "degenerate, grain key"
        bigint customer_key FK
        int placed_date_key FK
        int paid_date_key FK "NULL until reached"
        int shipped_date_key FK
        int delivered_date_key FK
        int cancelled_date_key FK
        decimal order_net_amount
        double hours_placed_to_paid
        double hours_paid_to_shipped
        double hours_shipped_to_delivered
    }
    fact_daily_order_backlog {
        int date_key FK "grain: date x status"
        int status_key FK
        bigint order_count "semi-additive"
        decimal total_value "semi-additive"
    }
```

## Dimension change handling

| Dimension | SCD1 (overwrite) | SCD2 (new version) | Unknown member (key −1) |
|---|---|---|---|
| dim_customer | name, email, phone | city, country, loyalty_tier ([ADR-001](adr/001-scd2-customer-location-and-tier.md)) | ✅ |
| dim_product | name, brand, is_active, category, parent_category | — (see note below) | ✅ |
| dim_date | static | — | ✅ (`date_key = -1`, for missing dates only, not for "not reached yet") |
| dim_payment_method | method_group | — | ✅ |
| dim_order_status | static | — | — (every status is known) |

**Note on dim_product :** the original plan had SCD2 on category. Silver keeps no product history, so `dim_product` is **SCD1**: category questions use each product's *current* category.
