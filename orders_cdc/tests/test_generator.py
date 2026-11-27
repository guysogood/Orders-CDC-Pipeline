"""Tests for the simulated CDC generator (src/generator/generate.py).

Run from the bundle root:  pytest tests/test_generator.py
"""

import glob
import json
import os
import sys
from collections import Counter

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "generator"))
import generate as g

SMALL = ["--seed", "7", "--rate", "40", "--initial-customers", "150"]


def run(out, *extra):
    return g.run(g.parse_args(["--output", str(out), *SMALL, *extra]))


def read_files(out):
    """{relative path: bytes} for every file the generator wrote."""
    files = {}
    for path in sorted(glob.glob(os.path.join(out, "**", "*.json"), recursive=True)):
        with open(path, "rb") as f:
            files[os.path.relpath(path, out)] = f.read()
    return files


def batch_events(out, batch):
    """All events that arrived in one batch, across tables, in file order."""
    events = []
    for path in sorted(glob.glob(os.path.join(out, "*", "arrival_date=*", f"batch_{batch:05d}.json"))):
        with open(path) as f:
            events += [json.loads(line) for line in f]
    return events


def ground_truth(out, batch):
    with open(os.path.join(out, "_ground_truth", f"batch_{batch:05d}.json")) as f:
        return json.load(f)


def sig(e):
    """Identity of an event: table, op, key, timestamp."""
    return (e["source"]["table"], e["op"], g.event_key(e), e["ts_ms"])


def asig(a):
    return (a["table"], a["op"], a["key"], a["ts_ms"])


@pytest.fixture(scope="module")
def landing(tmp_path_factory):
    """8 days of history with schema drift, then a second incremental run of 2 days."""
    out = tmp_path_factory.mktemp("landing")
    first = run(out, "--initial-days", "8", "--inject-drift", "true")
    second = run(out, "--days", "2")
    return out, first + second


# --------------------------------------------------------------------------- determinism


def test_same_seed_gives_identical_files(tmp_path):
    run(tmp_path / "a", "--initial-days", "4")
    run(tmp_path / "b", "--initial-days", "4")
    assert read_files(tmp_path / "a") == read_files(tmp_path / "b")


def test_different_seed_gives_different_files(tmp_path):
    run(tmp_path / "a", "--initial-days", "3")
    g.run(
        g.parse_args(
            [
                "--output",
                str(tmp_path / "b"),
                "--seed",
                "8",
                "--rate",
                "40",
                "--initial-customers",
                "150",
                "--initial-days",
                "3",
            ]
        )
    )
    assert read_files(tmp_path / "a") != read_files(tmp_path / "b")


def test_splitting_into_several_runs_changes_nothing(tmp_path):
    run(tmp_path / "one", "--initial-days", "5")
    run(tmp_path / "split", "--initial-days", "3")
    run(tmp_path / "split", "--days", "2")
    assert read_files(tmp_path / "one") == read_files(tmp_path / "split")


def test_refuses_to_continue_with_a_different_seed(tmp_path):
    run(tmp_path, "--initial-days", "2")
    with pytest.raises(SystemExit):
        g.run(g.parse_args(["--output", str(tmp_path), "--seed", "99", "--days", "1"]))


# --------------------------------------------------------------------------- shape of the feed


def test_event_shape_is_debezium_like(landing):
    out, _ = landing
    for e in batch_events(out, 3):
        assert set(e) == {"op", "ts_ms", "before", "after", "source"}
        assert e["op"] in ("c", "u", "d")
        assert (e["before"] is None) == (e["op"] == "c")
        assert (e["after"] is None) == (e["op"] == "d")
        assert e["source"]["table"] in g.TABLES


def test_op_mix_is_roughly_60_35_5(landing):
    _, summaries = landing
    normal = [s for s in summaries if s["batch"] > 0 and not s["drift_started"]]
    mix = Counter()
    for s in normal:
        mix.update(s["true_op_mix"])
    total = sum(mix.values())
    assert 0.50 < mix["c"] / total < 0.70
    assert 0.25 < mix["u"] / total < 0.45
    assert 0.02 < mix["d"] / total < 0.08


def test_payment_amount_arrives_as_string(landing):
    out, _ = landing
    payments = [e for e in batch_events(out, 3) if e["source"]["table"] == "payments"]
    assert payments and all(isinstance(e["after"]["amount"], str) for e in payments)


def test_products_have_no_price_column(landing):
    out, _ = landing
    products = [e for e in batch_events(out, 0) if e["source"]["table"] == "products"]
    assert products and all(not any(k.startswith("_") or "price" in k for k in e["after"]) for e in products)


# --------------------------------------------------------------------------- injected mess matches the ground truth


def test_duplicates_in_files_match_log(landing):
    out, summaries = landing
    for s in summaries:
        lines = [json.dumps(e, sort_keys=True) for e in batch_events(out, s["batch"])]
        extra_copies = len(lines) - len(set(lines))
        assert extra_copies == s["anomaly_counts"].get("duplicate", 0), f"batch {s['batch']}"


def test_late_events_arrive_in_next_batch_with_old_timestamp(landing):
    out, summaries = landing
    checked = 0
    for s in summaries[:-1]:
        nxt = {sig(e) for e in batch_events(out, s["batch"] + 1)}
        here = {sig(e) for e in batch_events(out, s["batch"])}
        next_day_start = g.day_start_ms(s["batch"] + 1)
        for a in s["anomalies"]:
            if a["type"] == "late_scheduled":
                assert asig(a) in nxt and asig(a) not in here
                assert a["ts_ms"] < next_day_start
                checked += 1
    assert checked > 0


def test_delete_arrives_before_its_create(landing):
    out, summaries = landing
    checked = 0
    for s in summaries[:-1]:
        for a in s["anomalies"]:
            if a["type"] != "delete_before_create":
                continue
            here = batch_events(out, s["batch"])
            nxt = batch_events(out, s["batch"] + 1)
            key = a["key"]
            assert any(e["op"] == "d" and g.event_key(e) == key for e in here if e["source"]["table"] == "order_items")
            assert not any(
                e["op"] == "c" and g.event_key(e) == key for e in here if e["source"]["table"] == "order_items"
            )
            assert any(e["op"] == "c" and g.event_key(e) == key for e in nxt if e["source"]["table"] == "order_items")
            checked += 1
    assert checked > 0


def test_schema_drift_adds_loyalty_tier_midway(landing):
    out, summaries = landing
    drift_batch = next(s["batch"] for s in summaries if s["drift_started"])
    assert drift_batch > 0
    before = [e for b in range(drift_batch) for e in batch_events(out, b) if e["source"]["table"] == "customers"]
    # anything stamped before the drift day has no loyalty_tier, even if it arrived late
    assert all(
        "loyalty_tier" not in e["after"] for e in before if e["after"] and e["ts_ms"] < g.day_start_ms(drift_batch)
    )
    backfill = [e for e in batch_events(out, drift_batch) if e["source"]["table"] == "customers" and e["op"] == "u"]
    assert sum(1 for e in backfill if e["after"].get("loyalty_tier") in g.TIERS) > 100


def test_malformed_records_are_logged_and_present(landing):
    out, summaries = landing
    reasons = Counter()
    for s in summaries:
        arrived = [sig(e) for e in batch_events(out, s["batch"])]
        for a in s["anomalies"]:
            if a["type"] == "malformed":
                assert asig(a) in arrived
                reasons[a["reason"]] += 1
    assert set(reasons) <= {"null_key", "negative_amount", "invalid_status", "zero_quantity"}
    assert sum(reasons.values()) > 0


# --------------------------------------------------------------------------- reference replay == true state


def is_valid(e):
    """The silver data-quality rules (dq-spec.md) that quarantine malformed records."""
    row = e["after"] if e["after"] is not None else e["before"]
    table = e["source"]["table"]
    if row.get(g.PRIMARY_KEYS[table]) is None:
        return False
    if table == "orders" and row.get("status") not in ("placed", "paid", "shipped", "delivered", "cancelled"):
        return False
    if table == "payments" and float(row["amount"]) < 0:
        return False
    return not (table == "order_items" and row["quantity"] <= 0)


def test_replaying_the_feed_rebuilds_the_true_source_state(landing):
    """Dedupe + drop invalid + latest-by-timestamp per key == what the source DB really holds.

    This is the contract silver must meet; the generator's own output must satisfy it first.
    """
    out, summaries = landing
    latest = {}
    for s in summaries:
        for e in batch_events(out, s["batch"]):
            if not is_valid(e):
                continue
            k = (e["source"]["table"], g.event_key(e))
            if k not in latest or e["ts_ms"] >= latest[k]["ts_ms"]:
                latest[k] = e

    with open(os.path.join(out, "_state", "state.json")) as f:
        state = json.load(f)
    pending = {(e["source"]["table"], g.event_key(e)) for e in state["deferred"]}

    replayed = {k: e["after"] for k, e in latest.items() if e["op"] != "d" and k not in pending}
    truth = {
        (t, int(key)): g.public(row)
        for t, rows in state["data"].items()
        for key, row in rows.items()
        if (t, int(key)) not in pending
    }
    assert replayed == truth


def test_true_state_is_consistent(landing):
    out, _ = landing
    with open(os.path.join(out, "_state", "state.json")) as f:
        data = json.load(f)["data"]
    for o in data["orders"].values():
        assert str(o["customer_id"]) in data["customers"], "customers with orders are never deleted"
    lines_by_order = Counter()
    for li in data["order_items"].values():
        assert str(li["order_id"]) in data["orders"]
        lines_by_order[li["order_id"]] += round(li["quantity"] * li["unit_price"] - li["discount_amount"], 2)
    for p in data["payments"].values():
        if p["status"] == "success":
            assert abs(float(p["amount"]) - lines_by_order[p["order_id"]]) < 0.01
