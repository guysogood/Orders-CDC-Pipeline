"""Simulated CDC feed for an e-commerce database.

Writes Debezium-style change events (JSON Lines) for six source tables into a
landing folder (a Unity Catalog Volume on Databricks, any folder locally), one
batch per simulated day. It deliberately injects the problems a real CDC feed has
(duplicates, late / out-of-order arrivals, a delete arriving before its create,
schema drift and malformed records) and records every injection in a
ground-truth log so the pipeline's handling can be tested.

Layout under --output:
    <table>/arrival_date=YYYY-MM-DD/batch_NNNNN.json   change events (JSON Lines)
    _ground_truth/batch_NNNNN.json                    what was injected in that batch
    _state/state.json                                 simulator state (true current data)

The first run (no state yet) simulates --initial-days of history; later runs
continue from the saved state, --days batches at a time. The same --seed and the
same sequence of runs always produce byte-identical files.

Usage:
    python generate.py --output /Volumes/orders_dev/raw/landing --seed 42
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import random
from datetime import UTC, datetime, timedelta

from faker import Faker

TABLES = ["categories", "products", "customers", "orders", "order_items", "payments"]
PRIMARY_KEYS = {
    "categories": "category_id",
    "products": "product_id",
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}
SIM_START = datetime(2026, 1, 1, tzinfo=UTC)
DAY_MS = 24 * 3600 * 1000
HOUR_MS = 3600 * 1000
MIN_MS = 60 * 1000

CITIES = {
    "TH": ["Bangkok", "Chiang Mai", "Phuket", "Khon Kaen", "Hat Yai", "Pattaya", "Nakhon Ratchasima", "Udon Thani"],
    "MY": ["Kuala Lumpur", "Penang"],
    "SG": ["Singapore"],
}
COUNTRY_WEIGHTS = [("TH", 0.9), ("MY", 0.06), ("SG", 0.04)]
TIERS = ["bronze", "silver", "gold", "platinum"]
TIER_WEIGHTS = [0.55, 0.28, 0.13, 0.04]
PAYMENT_METHODS = ["credit_card", "promptpay", "bank_transfer", "cod", "e_wallet"]
PAYMENT_WEIGHTS = [0.40, 0.30, 0.10, 0.10, 0.10]
CATEGORY_TREE = {
    "Electronics": ["Headphones", "Phones", "Laptops", "Accessories"],
    "Home": ["Lighting", "Kitchen", "Furniture"],
    "Fashion": ["Shoes", "Bags", "Clothing"],
    "Beauty": ["Skincare", "Makeup"],
}
BRANDS = ["Sonic", "Lumo", "Nordic", "Siam", "Kumo", "Orbit", "Vela", "Tara", "Mekong", "Zen"]
PRODUCT_NOUNS = {
    "Headphones": ["Wireless Earbuds", "Over-Ear Headphones", "Sport Earphones"],
    "Phones": ["Smartphone", "Phone Case", "Fast Charger"],
    "Laptops": ["Ultrabook", "Gaming Laptop", "Laptop Stand"],
    "Accessories": ["USB-C Cable", "Power Bank", "Mouse"],
    "Lighting": ["Desk Lamp", "LED Strip", "Floor Lamp"],
    "Kitchen": ["Rice Cooker", "Kettle", "Knife Set"],
    "Furniture": ["Office Chair", "Bookshelf", "Side Table"],
    "Shoes": ["Running Shoes", "Sandals", "Sneakers"],
    "Bags": ["Backpack", "Tote Bag", "Travel Duffel"],
    "Clothing": ["T-Shirt", "Rain Jacket", "Linen Shirt"],
    "Skincare": ["Sunscreen", "Face Serum", "Moisturiser"],
    "Makeup": ["Lipstick", "Foundation", "Mascara"],
}


# --------------------------------------------------------------------------- helpers


def fmt_ts(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=UTC).strftime("%Y-%m-%d %H:%M:%S")


def day_start_ms(day: int) -> int:
    return int((SIM_START + timedelta(days=day)).timestamp() * 1000)


def batch_rng(seed: int, batch: int, purpose: str) -> random.Random:
    """Independent, reproducible random stream per (seed, batch, purpose)."""
    digest = hashlib.sha256(f"{seed}:{batch}:{purpose}".encode()).hexdigest()
    return random.Random(int(digest[:16], 16))


def weighted(rng: random.Random, items, weights):
    return rng.choices(items, weights=weights, k=1)[0]


def thai_phone(rng: random.Random) -> str:
    return f"0{rng.choice([6, 8, 9])}{rng.randint(0, 9)}-{rng.randint(0, 999):03d}-{rng.randint(0, 9999):04d}"


# --------------------------------------------------------------------------- state


def new_state(seed: int) -> dict:
    return {
        "version": 1,
        "seed": seed,
        "next_batch": 0,
        "next_day": 0,
        "drift_active": False,
        "next_id": {
            "categories": 1,
            "products": 501,
            "customers": 101,
            "orders": 9001,
            "order_items": 70001,
            "payments": 8001,
        },
        # True current state of the source database, keyed by table then str(pk).
        "data": {t: {} for t in TABLES},
        # Customers that have at least one order (never deleted).
        "customers_with_orders": [],
        # Planned future changes, each {"ts": ms, "seq": n, "op", "table", "key", "row"/"changes"}.
        "scheduled": [],
        "seq": 0,
        # Events held back by the "late arrival" injection, emitted with the next batch.
        "deferred": [],
    }


def next_id(state: dict, table: str) -> int:
    value = state["next_id"][table]
    state["next_id"][table] += 1
    return value


def schedule(state: dict, ts: int, op: str, table: str, key: int, row: dict | None = None, changes=None):
    state["seq"] += 1
    state["scheduled"].append(
        {"ts": ts, "seq": state["seq"], "op": op, "table": table, "key": key, "row": row, "changes": changes}
    )


# --------------------------------------------------------------------------- planning (what happens in the source DB)


def plan_catalog(state: dict, rng: random.Random):
    """Categories and products, created at the very start of the simulation."""
    t0 = day_start_ms(0)
    category_ids = {}
    for parent, children in CATEGORY_TREE.items():
        pid = next_id(state, "categories")
        category_ids[parent] = pid
        schedule(state, t0, "c", "categories", pid, {"category_id": pid, "name": parent, "parent_category_id": None})
        for child in children:
            cid = next_id(state, "categories")
            category_ids[child] = cid
            schedule(state, t0, "c", "categories", cid, {"category_id": cid, "name": child, "parent_category_id": pid})
    for child, nouns in PRODUCT_NOUNS.items():
        for noun in nouns:
            for brand in rng.sample(BRANDS, 4):
                pid = next_id(state, "products")
                schedule(
                    state,
                    t0 + MIN_MS,
                    "c",
                    "products",
                    pid,
                    {
                        "product_id": pid,
                        "name": f"{brand} {noun}",
                        "brand": brand,
                        "category_id": category_ids[child],
                        "is_active": True,
                        # internal only (underscore keys are never emitted): the source has no price column
                        "_list_price": round(round(rng.uniform(150, 25000), -1) - 0.01, 2),
                    },
                )


def make_customer(state: dict, rng: random.Random, fake: Faker, cid: int, ts: int) -> dict:
    country = weighted(rng, [c for c, _ in COUNTRY_WEIGHTS], [w for _, w in COUNTRY_WEIGHTS])
    name = fake.name()
    handle = name.lower().replace(" ", ".").replace("'", "")
    row = {
        "customer_id": cid,
        "name": name,
        "email": f"{handle}{cid}@example.com",
        "phone": thai_phone(rng),
        "city": rng.choice(CITIES[country]),
        "country": country,
        "updated_at": fmt_ts(ts),
    }
    if state["drift_active"]:
        row["loyalty_tier"] = weighted(rng, TIERS, TIER_WEIGHTS)
    return row


def plan_order(state: dict, rng: random.Random, customer_id: int, ts: int):
    """Plan one order's whole life: lines, an optional line removal, payments, status changes."""
    products = [p for p in state["data"]["products"].values() if p["is_active"]]
    oid = next_id(state, "orders")
    schedule(
        state,
        ts,
        "c",
        "orders",
        oid,
        {"order_id": oid, "customer_id": customer_id, "status": "placed", "order_ts": fmt_ts(ts), "currency": "THB"},
    )
    lines = []
    for product in rng.sample(products, rng.choices([1, 2, 3, 4], weights=[0.35, 0.35, 0.2, 0.1])[0]):
        lid = next_id(state, "order_items")
        qty = rng.choices([1, 2, 3], weights=[0.7, 0.2, 0.1])[0]
        price = product["_list_price"]
        discount = round(price * qty * rng.choice([0, 0, 0, 0.05, 0.1]), 2)
        line = {
            "order_item_id": lid,
            "order_id": oid,
            "product_id": product["product_id"],
            "quantity": qty,
            "unit_price": price,
            "discount_amount": discount,
        }
        lines.append(line)
        schedule(state, ts, "c", "order_items", lid, line)

    # Customer removes a line shortly after placing the order (a real hard delete in the source).
    if len(lines) > 1 and rng.random() < 0.35:
        removed = lines.pop(rng.randrange(len(lines)))
        schedule(state, ts + rng.randint(1, 15) * MIN_MS, "d", "order_items", removed["order_item_id"])

    total = round(sum(line["quantity"] * line["unit_price"] - line["discount_amount"] for line in lines), 2)
    method = weighted(rng, PAYMENT_METHODS, PAYMENT_WEIGHTS)
    t = ts + 16 * MIN_MS

    if rng.random() < 0.10:  # a failed attempt first
        t += rng.randint(1, 30) * MIN_MS
        pay_id = next_id(state, "payments")
        schedule(state, t, "c", "payments", pay_id, payment_row(pay_id, oid, method, total, "failed", t))

    if rng.random() < 0.06:  # cancelled before payment
        schedule(state, t + rng.randint(5, 600) * MIN_MS, "u", "orders", oid, changes={"status": "cancelled"})
        return

    t += rng.randint(1, 180) * MIN_MS
    pay_id = next_id(state, "payments")
    schedule(state, t, "c", "payments", pay_id, payment_row(pay_id, oid, method, total, "success", t))
    schedule(state, t, "u", "orders", oid, changes={"status": "paid"})
    t += rng.randint(4, 48) * HOUR_MS
    schedule(state, t, "u", "orders", oid, changes={"status": "shipped"})
    if rng.random() < 0.97:  # a few parcels are still in transit "forever" (open backlog)
        t += rng.randint(24, 120) * HOUR_MS
        schedule(state, t, "u", "orders", oid, changes={"status": "delivered"})


def payment_row(pay_id: int, order_id: int, method: str, amount: float, status: str, ts: int) -> dict:
    # amount arrives as a string on purpose (silver must cast it)
    return {
        "payment_id": pay_id,
        "order_id": order_id,
        "method": method,
        "amount": f"{amount:.2f}",
        "status": status,
        "paid_ts": fmt_ts(ts),
    }


def plan_day(state: dict, day: int, rate: int, rng: random.Random, fake: Faker, initial_customers: int):
    start = day_start_ms(day)

    def at() -> int:
        return start + rng.randint(0, DAY_MS - 1)

    customers = state["data"]["customers"]
    # Customers able to order today: created on an earlier day.
    eligible = [int(k) for k, c in customers.items() if c["_created_ms"] < start]

    # New customers (day 0 creates the initial customer base).
    n_new_customers = initial_customers if day == 0 else max(1, int(rate * rng.uniform(0.08, 0.12)))
    for _ in range(n_new_customers):
        cid = next_id(state, "customers")
        ts = at()
        row = make_customer(state, rng, fake, cid, ts)
        schedule(state, ts, "c", "customers", cid, row)
        # reserve the key now so later planning in this run sees it exists
        customers[str(cid)] = {**row, "_created_ms": ts, "_planned": True}

    if not eligible:
        return

    # New orders.
    for _ in range(int(rate * rng.uniform(0.8, 1.2))):
        customer_id = rng.choice(eligible)
        if customer_id not in state["customers_with_orders"]:
            state["customers_with_orders"].append(customer_id)
        plan_order(state, rng, customer_id, at())

    # Customer updates: moves (SCD2), phone/name corrections (SCD1), tier changes after drift (SCD2).
    for _ in range(int(rate * rng.uniform(0.25, 0.35))):
        cid = rng.choice(eligible)
        kinds = ["move", "phone", "name"] + (["tier", "tier"] if state["drift_active"] else [])
        kind = rng.choice(kinds)
        if kind == "move":
            country = customers[str(cid)]["country"]
            changes = {"city": rng.choice(CITIES[country])}
        elif kind == "phone":
            changes = {"phone": thai_phone(rng)}
        elif kind == "name":
            changes = {"name": fake.name()}
        else:
            changes = {"loyalty_tier": weighted(rng, TIERS, TIER_WEIGHTS)}
        schedule(state, at(), "u", "customers", cid, changes=changes)

    # Product updates: rename (SCD1) or re-categorise (SCD2).
    products = state["data"]["products"]
    for _ in range(rng.randint(0, 3)):
        pid = int(rng.choice(list(products)))
        if rng.random() < 0.5:
            changes = {"name": products[str(pid)]["name"] + " v2"}
        else:
            leaf_ids = [int(k) for k, c in state["data"]["categories"].items() if c["parent_category_id"] is not None]
            changes = {"category_id": rng.choice(leaf_ids)}
        schedule(state, at(), "u", "products", pid, changes=changes)

    # Customer deletes: only customers who never ordered (GDPR-style account removal).
    never_ordered = sorted(set(eligible) - set(state["customers_with_orders"]))
    for cid in rng.sample(never_ordered, min(len(never_ordered), max(1, rate // 50))):
        eligible.remove(cid)
        state["customers_with_orders"].append(cid)  # block future orders for this id
        schedule(state, at(), "d", "customers", cid)


# --------------------------------------------------------------------------- applying planned changes -> events


def apply_due(state: dict, until_ms: int) -> list[dict]:
    """Apply scheduled changes with ts < until_ms to the true state, return Debezium-style events."""
    due = sorted((s for s in state["scheduled"] if s["ts"] < until_ms), key=lambda s: (s["ts"], s["seq"]))
    state["scheduled"] = [s for s in state["scheduled"] if s["ts"] >= until_ms]
    events = []
    for item in due:
        table, key, op = item["table"], str(item["key"]), item["op"]
        rows = state["data"][table]
        current = rows.get(key)
        if current is not None and current.get("_planned"):
            current = None  # reserved but not yet created
        if op == "c":
            after = dict(item["row"])
            if table == "customers":
                rows[key] = {**after, "_created_ms": rows.get(key, {}).get("_created_ms", item["ts"])}
            else:
                rows[key] = after
            events.append(event("c", table, item["ts"], None, public(after)))
        elif op == "u":
            if current is None:
                continue  # entity deleted meanwhile
            before = public(current)
            changed = dict(item["changes"])
            if table == "customers":
                changed["updated_at"] = fmt_ts(item["ts"])
                if state["drift_active"] and "loyalty_tier" not in current:
                    changed.setdefault("loyalty_tier", None)  # column exists now, value not backfilled yet
            current.update(changed)
            events.append(event("u", table, item["ts"], before, public(current)))
        elif op == "d":
            if current is None:
                continue
            before = public(current)
            del rows[key]
            events.append(event("d", table, item["ts"], before, None))
    return events


def public(row: dict) -> dict:
    """Drop simulator-internal fields (underscore prefix)."""
    return {k: v for k, v in row.items() if not k.startswith("_")}


def event(op: str, table: str, ts: int, before, after) -> dict:
    return {
        "op": op,
        "ts_ms": ts,
        "before": before,
        "after": after,
        "source": {"connector": "simulated", "db": "shop", "table": table},
    }


def activate_drift(state: dict, rng: random.Random, ts: int):
    """Source team adds loyalty_tier and backfills it: one update per existing customer."""
    state["drift_active"] = True
    for key, row in state["data"]["customers"].items():
        if row.get("_planned"):
            continue
        schedule(
            state,
            ts + rng.randint(0, 2 * HOUR_MS),
            "u",
            "customers",
            int(key),
            changes={"loyalty_tier": weighted(rng, TIERS, TIER_WEIGHTS)},
        )


# --------------------------------------------------------------------------- injecting mess (arrival, not source truth)


def event_key(e: dict):
    row = e["after"] if e["after"] is not None else e["before"]
    return row.get(PRIMARY_KEYS[e["source"]["table"]]) if row else None


def inject_mess(events: list[dict], state: dict, rng: random.Random, args, batch: int, day: int):
    """Turn the day's true events into what actually arrives. Returns (arriving, anomalies)."""
    anomalies = []

    def log(kind: str, e: dict, **extra):
        anomalies.append(
            {
                "type": kind,
                "table": e["source"]["table"],
                "op": e["op"],
                "key": event_key(e),
                "ts_ms": e["ts_ms"],
                **extra,
            }
        )

    arriving = []
    # 1. Events held back from the previous batch arrive now (late / out of order).
    for e in state["deferred"]:
        log("late_arrival", e, original_batch=batch - 1, arrived_batch=batch)
        arriving.append(e)
    state["deferred"] = []

    # 2. Delete before create: a line created and removed today; hold its create back one batch.
    held = set()
    created = {(e["source"]["table"], event_key(e)): i for i, e in enumerate(events) if e["op"] == "c"}
    pairs = [
        (created[("order_items", event_key(e))], i)
        for i, e in enumerate(events)
        if e["op"] == "d" and e["source"]["table"] == "order_items" and ("order_items", event_key(e)) in created
    ]
    if pairs and args.delete_before_create:
        c_idx, _ = rng.choice(pairs)
        held.add(c_idx)
        state["deferred"].append(events[c_idx])
        log("delete_before_create", events[c_idx], held_until_batch=batch + 1)

    # 3. Late arrivals: a share of today's events arrives with the next batch.
    for i, e in enumerate(events):
        if i in held:
            continue
        if e["source"]["table"] in ("categories", "products") and batch == 0:
            arriving.append(e)  # keep reference data on time in the first batch
        elif rng.random() < args.late_pct / 100:
            state["deferred"].append(e)
            log("late_scheduled", e, arrives_batch=batch + 1)
        else:
            arriving.append(e)

    # 4. Duplicates: exact copies, as at-least-once delivery would produce.
    for e in list(arriving):
        if rng.random() < args.duplicate_pct / 100:
            arriving.insert(rng.randint(0, len(arriving)), copy.deepcopy(e))
            log("duplicate", e)

    # 5. Malformed records (never applied to the true state; silver must quarantine them).
    orders = list(state["data"]["orders"].values())
    n_bad = sum(1 for _ in arriving if rng.random() < args.malformed_pct / 100) if orders else 0
    for _ in range(n_bad):
        order = rng.choice(orders)
        ts = day_start_ms(day) + rng.randint(0, DAY_MS - 1)
        kind = rng.choice(["null_key", "negative_amount", "invalid_status", "zero_quantity"])
        if kind == "null_key":
            bad = event("c", "orders", ts, None, {**order, "order_id": None, "status": "placed"})
        elif kind == "negative_amount":
            pid = next_id(state, "payments")
            bad = event(
                "c", "payments", ts, None, payment_row(pid, order["order_id"], "credit_card", -50.0, "success", ts)
            )
        elif kind == "invalid_status":
            bad = event("u", "orders", ts, dict(order), {**order, "status": "teleported"})
        else:
            lid = next_id(state, "order_items")
            bad = event(
                "c",
                "order_items",
                ts,
                None,
                {
                    "order_item_id": lid,
                    "order_id": order["order_id"],
                    "product_id": 501,
                    "quantity": 0,
                    "unit_price": 100.0,
                    "discount_amount": 0.0,
                },
            )
        arriving.insert(rng.randint(0, len(arriving)), bad)
        log("malformed", bad, reason=kind)

    return arriving, anomalies


# --------------------------------------------------------------------------- writing


def write_json(path: str, obj, sort_keys: bool = True) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, sort_keys=sort_keys, separators=(",", ":"))
    os.replace(tmp, path)


def write_batch(output: str, batch: int, arrival_date: str, arriving: list[dict]) -> dict:
    """One JSON Lines file per table. Written to a temp name, then renamed so Auto Loader never sees half a file."""
    counts = {}
    for table in TABLES:
        rows = [e for e in arriving if e["source"]["table"] == table]
        if not rows:
            continue
        folder = os.path.join(output, table, f"arrival_date={arrival_date}")
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, f"batch_{batch:05d}.json")
        with open(path + ".tmp", "w") as f:
            f.writelines(json.dumps(e, sort_keys=True, separators=(",", ":")) + "\n" for e in rows)
        os.replace(path + ".tmp", path)
        counts[table] = len(rows)
    return counts


def load_state(output: str, seed: int) -> dict | None:
    path = os.path.join(output, "_state", "state.json")
    if not os.path.exists(path):
        return None
    with open(path) as f:
        state = json.load(f)
    if state["seed"] != seed:
        raise SystemExit(f"State in {path} was created with seed {state['seed']}, not {seed}. Use a fresh --output.")
    return state


# --------------------------------------------------------------------------- main


def run(args) -> list[dict]:
    state = load_state(args.output, args.seed)
    first_run = state is None
    if first_run:
        state = new_state(args.seed)
        plan_catalog(state, batch_rng(args.seed, 0, "catalog"))
    # The first run always builds the history; --days only applies to later runs.
    days = args.initial_days if first_run else (args.days or 1)
    drift_day = state["next_day"] + days // 2 if args.inject_drift and not state["drift_active"] else None

    summaries = []
    for _ in range(days):
        batch, day = state["next_batch"], state["next_day"]
        rng = batch_rng(args.seed, batch, "plan")
        fake = Faker("en_US")
        fake.seed_instance(int(hashlib.sha256(f"{args.seed}:{batch}:faker".encode()).hexdigest()[:8], 16))

        if day == drift_day:
            activate_drift(state, rng, day_start_ms(day))
        plan_day(state, day, args.rate, rng, fake, args.initial_customers)
        events = apply_due(state, day_start_ms(day + 1))
        state["next_day"] += 1

        arrival_date = (SIM_START + timedelta(days=day)).strftime("%Y-%m-%d")
        arriving, anomalies = inject_mess(events, state, batch_rng(args.seed, batch, "mess"), args, batch, day)
        counts = write_batch(args.output, batch, arrival_date, arriving)

        op_mix = {op: sum(1 for e in events if e["op"] == op) for op in ("c", "u", "d")}
        summary = {
            "batch": batch,
            "arrival_date": arrival_date,
            "drift_active": state["drift_active"],
            "drift_started": day == drift_day,
            "true_events": len(events),
            "true_op_mix": op_mix,
            "arriving_events_by_table": counts,
            "anomaly_counts": {
                k: sum(1 for a in anomalies if a["type"] == k) for k in sorted({a["type"] for a in anomalies})
            },
            "anomalies": anomalies,
        }
        write_json(os.path.join(args.output, "_ground_truth", f"batch_{batch:05d}.json"), summary)
        state["next_batch"] += 1
        summaries.append(summary)
        print(
            f"batch {batch:05d} {arrival_date}: {len(events)} true events {op_mix}, "
            f"{sum(counts.values())} arriving, anomalies {summary['anomaly_counts']}"
        )

    # keep insertion order: the simulator iterates over these dicts, so reordering would change later batches
    write_json(os.path.join(args.output, "_state", "state.json"), state, sort_keys=False)
    return summaries


def str2bool(v: str) -> bool:
    return str(v).strip().lower() in ("1", "true", "yes", "y")


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--output", required=True, help="Landing folder, e.g. /Volumes/orders_dev/raw/landing")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--rate", type=int, default=300, help="New orders per simulated day (about 8 events each)")
    p.add_argument("--days", type=int, default=None, help="Batches (simulated days) per run, after the first")
    p.add_argument("--initial-days", type=int, default=60, help="Days of history written by the first run")
    p.add_argument("--initial-customers", type=int, default=3000)
    p.add_argument("--duplicate-pct", type=float, default=2.0)
    p.add_argument("--late-pct", type=float, default=3.0)
    p.add_argument("--malformed-pct", type=float, default=0.5)
    p.add_argument("--delete-before-create", type=str2bool, default=True)
    p.add_argument("--inject-drift", type=str2bool, default=False, help="Add loyalty_tier midway through this run")
    return p.parse_args(argv)


if __name__ == "__main__":
    run(parse_args())
