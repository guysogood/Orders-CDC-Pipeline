# ADR-001: SCD2 on customer city, country and loyalty tier; SCD1 on name, email and phone

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

Q2 asks for revenue by loyalty tier **as of the time of purchase**. Customers change city and tier over time. In the mock data, customer 101 moves from Bangkok to Phuket and later becomes `gold`. If the dimension only kept the current values, the February order would be wrongly credited to a gold customer in Phuket.

## Options

| Option | Effect |
|---|---|
| SCD1 everywhere (overwrite) | Simple, but history is lost: every past order shows today's tier |
| SCD2 everywhere | Full history, but a typo fix in a name creates a new version and inflates the row count for no analytical reason |
| SCD3 (previous_tier column) | Keeps only one previous value and can't answer "tier on 2026-02-01" in general |
| **SCD2 on attributes we analyse by, SCD1 on corrections** | History where it matters, no noise where it doesn't |

## Decision

- **SCD2:** `city`, `country`, `loyalty_tier`. These are segmentation attributes and the business asks about them "as of" a date.
- **SCD1:** `name`, `email`, `phone`. Changes to these are corrections or contact updates, and nobody reports revenue by phone number.
- Each fact stores the `customer_key` valid at the event time: `valid_from <= event_ts < valid_to`.
- The validity ranges are rebuilt from the **ordered** history (by `event_ts`), so out-of-order events still produce correct, non-overlapping ranges.

## Consequences

- Q2 is a plain join on `customer_key`, with no date-range logic at query time.
- Customer-level questions (Q5) must group by the durable `customer_id`.
- An SCD1 change must update **every** version row of that customer, not only the current one.
- Before the schema drift, `loyalty_tier` is shown as `'unknown'` (not NULL), so it appears as an explicit group in reports.
