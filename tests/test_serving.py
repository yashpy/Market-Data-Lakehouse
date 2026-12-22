"""Landing files -> warehouse, and clickstream -> recommendations -> read model."""

import json
import re
from pathlib import Path

import duckdb
import pytest

from clickstream import simulator
from lakehouse import clickstream_loader, publish, recommend, tick_loader, transform
from lakehouse.symbols import SECTOR_OF


@pytest.fixture
def con():
    return duckdb.connect(":memory:")


def _file(path, *rows):
    path.write_text("".join(
        json.dumps({"symbol": s, "event_time": t, "price": p, "ingest_seq": q}) + "\n" for s, t, p, q in rows
    ))


def test_replayed_batch_collapses_and_files_load_once(con, tmp_path):
    a = ("AAPL", "2026-05-01T13:00:00.000001Z", 100.0, 0)
    fix = ("AAPL", "2026-05-01T13:00:00.000001Z", 101.0, 1)
    _file(tmp_path / "ticks-0-0-0.jsonl", a)
    assert tick_loader.land(con, str(tmp_path)) == 1
    _file(tmp_path / "ticks-0-0-1.jsonl", a, fix)  # replay with a different batch boundary
    assert tick_loader.land(con, str(tmp_path)) == 2
    assert tick_loader.land(con, str(tmp_path)) == 0
    transform.build_curated(con)
    assert con.execute("SELECT price, ingest_seq FROM fct_latest_price").fetchall() == [(101.0, 1)]


def _events(con, *rows):
    clickstream_loader.ensure_raw_table(con)
    con.executemany(
        "INSERT INTO raw_clickstream (event_id, event_type, user_id, properties, ingest_seq) VALUES (?, ?, ?, ?, ?)",
        [(f"e{i}", kind, user, json.dumps({"symbol": sym}), i) for i, (user, kind, sym) in enumerate(rows)],
    )
    clickstream_loader.build_curated(con)


def test_recommends_what_similar_users_touch_and_skips_owned(con):
    _events(
        con,
        ("a", "click", "AAPL"), ("a", "click", "MSFT"),
        ("b", "click", "AAPL"), ("b", "click", "MSFT"), ("b", "click", "NVDA"),
        ("c", "click", "XOM"), ("c", "click", "CVX"),
        ("me", "purchase", "AAPL"),
    )
    recommend.build(con)
    recs = [r[0] for r in con.execute(
        "SELECT symbol FROM mart_user_recommendations WHERE user_id = 'me' ORDER BY rank").fetchall()]
    assert recs == ["MSFT", "NVDA"]  # closest first, nothing from energy, AAPL already owned


def test_recovers_planted_sector_affinity(con, tmp_path):
    simulator.run(simulator.generate_events(20_000, spike=10), 4, str(tmp_path))
    clickstream_loader.ensure_raw_table(con)
    clickstream_loader.land(con, str(tmp_path))
    clickstream_loader.build_curated(con)
    recommend.build(con)
    top = con.execute("SELECT user_id, symbol FROM mart_user_recommendations WHERE rank = 1").fetchall()
    hits = sum(SECTOR_OF[s] == simulator.home_sector(u) for u, s in top) / len(top)
    assert hits > 0.6  # chance is about 0.2


def test_publish_writes_ranked_json_with_expiry(con):
    class Fake:
        def __init__(self):
            self.kv = {}

        def pipeline(self, transaction):
            return self

        def set(self, key, value, ex=None):
            self.kv[key] = (json.loads(value), ex)

        def execute(self):
            pass

    _events(con, ("a", "click", "AAPL"), ("a", "click", "MSFT"), ("b", "click", "AAPL"))
    recommend.build(con)
    fake = Fake()
    assert publish.publish(con, fake) == 2
    recs, ttl = fake.kv["recs:user:b"]
    assert recs[0]["symbol"] == "MSFT" and ttl == publish.TTL_SECONDS
    assert fake.kv["recs:popular"][0][0]["symbol"] == "AAPL"


def test_go_and_python_catalogs_match():
    src = (Path(__file__).parents[1] / "services/internal/tick/tick.go").read_text()
    block = src.split("var Symbols = []string{")[1].split("}")[0]
    assert set(re.findall(r'"(\w+)"', block)) == set(SECTOR_OF)
