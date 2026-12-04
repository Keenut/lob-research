"""Tests for features.py.
By hand, on fake engine outputs (no C++ needed): OFI with the price going up, staying and going down on
each side; imbalance, spread and weighted mid; runs (sync, resync after an unsynced stretch, resync on
the gap event itself, an old event after a gap, a new session, stale events) and the carry of the open
run from one chunk to the next; trades in (E(n-1), E(n)] (bounds, other sessions, E going backwards);
the days that a window cuts.
With the C++ engines: every column against a naive per-event reference (the Python book of replay.py,
whose object is replaced at every sync, so `book is previous_book` tells the run apart without the
U/u rule; a linear scan over the trades) on random multi-session streams split into 1 to 3 chunks; end
to end raw log with depth and trade lines -> etl.py -> features.py -> one Parquet file per day."""
import importlib.util
import json
import random
import sys
from datetime import datetime, timezone
from fractions import Fraction

import numpy as np
import pytest

import bookdata
import etl
import features
import replay

needs_cpp = pytest.mark.skipif(importlib.util.find_spec("lobcpp") is None, reason="C++ module lobcpp not built")
LOT = bookdata.QTY_SCALE
MIDNIGHT_MS = (1_767_225_600 + 86_400) * 1000        # 2026-01-02T00:00:00Z


# ---------------------------------------------------------------- fake engine outputs

def fake_chunk(rows, depth, first=0):
    """rows: (status, session, U, u, E, bids, asks), bids and asks [(price in ticks, qty in BTC)] best
    first (empty while not synced); first: position of the first row in the stream (rx = 1000 * position).
    Returns (ev, out) as bookdata.load_events and process(..., depth) give them."""
    n = len(rows)
    ev = {"rx": (first + np.arange(n, dtype=np.int64)) * 1000, "session": np.array([r[1] for r in rows], np.int64),
          "first_id": np.array([r[2] for r in rows], np.int64), "last_id": np.array([r[3] for r in rows], np.int64),
          "event_ms": np.array([r[4] for r in rows], np.int64)}
    out = {"status": np.array([r[0] for r in rows], np.int8)}
    for name, k in (("top_bid", 5), ("top_ask", 6)):
        px, qty = np.zeros((n, depth), np.int64), np.zeros((n, depth), np.int64)
        for i, r in enumerate(rows):
            for j, (p, q) in enumerate(r[k]):
                px[i, j], qty[i, j] = p, round(q * LOT)
        out[name + "_px"], out[name + "_qty"] = px, qty
    return ev, out


def trades_of(rows):
    """rows: (session, T, qty in BTC, buyer_is_maker)."""
    if not rows:
        return features.Trades(*(np.zeros(0, t) for t in (np.int64, np.int64, np.int64, bool)))
    s, t, q, m = zip(*rows)
    return features.Trades(np.array(s), np.array(t), np.array([round(x * LOT) for x in q]), np.array(m))


def build(rows, depth, trades=(), cuts=()):
    """FeatureBuilder over the rows, split into chunks before the given row positions."""
    b = features.FeatureBuilder(depth)
    bounds = [0, *cuts, len(rows)]
    parts = [b.add(*fake_chunk(rows[lo:hi], depth, lo), trades_of(list(trades))) for lo, hi in zip(bounds, bounds[1:])]
    return {k: np.concatenate([p[k] for p in parts]) for k in parts[0]}


def assert_rows_equal(got, want, close=("wmid",)):
    assert list(got) == list(want)
    for k in want:
        if k in close:
            np.testing.assert_allclose(got[k], want[k], rtol=1e-13, atol=0, err_msg=k)
        else:
            np.testing.assert_array_equal(got[k], want[k], err_msg=k)


# ---------------------------------------------------------------- by hand

def test_ofi_by_hand():
    """Level 1, quantities in BTC. Row 1: the bid moves up with 1 BTC (+1) and the ask grows from 3 to 5
    at the same price (-2): -1. Row 2: the bid grows from 1 to 4 (+3), the ask moves down with 2 BTC
    (-2): +1. Row 3: the bid moves down (its 4 BTC gone: -4), the ask moves up (its 2 BTC gone: +2): -2.
    Row 4: nothing changes: 0."""
    rows = [(0, 1, 100, 105, 1000, [(1000, 2)], [(1010, 3)]),
            (0, 1, 106, 110, 1100, [(1001, 1)], [(1010, 5)]),
            (0, 1, 111, 115, 1200, [(1001, 4)], [(1008, 2)]),
            (0, 1, 116, 120, 1300, [(999, 7)], [(1009, 6)]),
            (0, 1, 121, 125, 1400, [(999, 7)], [(1009, 6)])]
    f = build(rows, 1)
    np.testing.assert_array_equal(f["ofi_1"], [np.nan, -1.0, 1.0, -2.0, 0.0])
    assert f["run_start"].tolist() == [True, False, False, False, False]
    assert f["bid_px"].tolist() == [10.0, 10.01, 10.01, 9.99, 9.99]
    assert f["spread_ticks"].tolist() == [10, 9, 7, 10, 10]
    assert list(f) == features.columns(1) and "imb_5" not in f       # imbalance only for k <= depth


def test_imbalance_spread_weighted_mid_and_missing_levels():
    """Bids 3, 1, 1, 1, 1 BTC (5 levels), asks 1, 2, 3, 1, 1, 4 BTC (6 levels), depth 10: imb_1 =
    (3 - 1) / 4, imb_5 = (7 - 8) / 15, imb_10 = (7 - 12) / 19 (missing levels count 0). Weighted mid
    (10.02 * 3 + 10.00 * 1) / 4 = 10.015. Row 2: the 5th bid level is gone, so ofi_5 is missing too.
    Row 3: no ask at all: no mid, spread or weighted mid; imbalance 1."""
    bids = [(1000, 3), (999, 1), (998, 1), (997, 1), (996, 1)]
    asks = [(1002, 1), (1003, 2), (1004, 3), (1005, 1), (1006, 1), (1007, 4)]
    rows = [(0, 1, 100, 105, 1000, bids, asks), (0, 1, 106, 110, 1100, bids[:4], asks),
            (0, 1, 111, 115, 1200, bids[:4], [])]
    f = build(rows, 10)
    assert f["imb_1"][0] == 0.5 and f["imb_5"][0] == -1 / 15 and f["imb_10"][0] == -5 / 19
    assert f["mid"][0] == 10.01 and f["spread_ticks"][0] == 2
    assert f["wmid"][0] == pytest.approx(10.015, rel=1e-15)
    assert [np.isnan(f[f"ofi_{m}"][1]) for m in range(1, 11)] == [False] * 4 + [True] * 6
    assert f["ofi_1"][1] == 0.0
    assert np.isnan(f["mid"][2]) and np.isnan(f["spread_ticks"][2]) and np.isnan(f["wmid"][2])
    assert np.isnan(f["ask_px"][2]) and f["bid_px"][2] == 10.0 and f["imb_1"][2] == 1.0
    assert np.isnan(f["ofi_1"][2])                              # the ask of row 3 is missing


B, A = [(1000, 1)], [(1001, 1)]
RUNS = [  # (status, session, U, u, E, bids, asks): 1 not synced, 0 applied, 2 stale
    (1, 1, 90, 95, 1000, [], []),
    (0, 1, 100, 105, 1100, B, A),       # sync: run start
    (0, 1, 106, 110, 1200, B, A),
    (2, 1, 101, 104, 1250, B, A),       # stale: no row, the run goes on
    (0, 1, 111, 115, 1300, B, A),
    (0, 1, 120, 125, 1400, B, A),       # gap (116..119 missing) and resync on this very event: run start
    (1, 1, 130, 135, 1500, [], []),     # gap without a usable snapshot
    (0, 1, 140, 145, 1600, B, A),       # resync: run start
    (0, 1, 146, 150, 1700, B, A),
    (1, 1, 160, 165, 1800, [], []),     # gap ...
    (0, 1, 151, 155, 1900, B, A),       # ... then an OLD event resyncs: U <= u(prev) + 1, but the book was rebuilt
    (0, 2, 156, 160, 2000, B, A),       # new session synced on its first event: run start, although its
    (0, 2, 161, 165, 2100, B, A),       # ids continue the old session's (only the session tells)
]


def test_runs():
    f = build(RUNS, 1)
    assert f["last_id"].tolist() == [105, 110, 115, 125, 145, 150, 155, 160, 165]
    assert f["run_start"].tolist() == [True, False, False, True, True, False, True, True, False]
    assert (np.isnan(f["ofi_1"]) == f["run_start"]).all() and (np.isnan(f["trade_count"]) == f["run_start"]).all()
    assert f["event_ms"].tolist() == [1100, 1200, 1300, 1400, 1600, 1700, 1900, 2000, 2100]


@pytest.mark.parametrize("cuts", [(c,) for c in range(len(RUNS) + 1)] + [(2, 5), (3, 4), (4, 4), (6, 7, 10), (9, 10, 11)])
def test_chunks_give_the_same_rows(cuts):
    """The open run is carried from chunk to chunk: every split gives the rows of one chunk, also with
    a boundary right after an unsynced event (which closes the run) or right after a stale event."""
    trades = [(1, 1150, 0.5, False), (1, 1300, 0.25, True), (1, 1700, 1.0, False), (2, 2050, 2.0, True)]
    assert_rows_equal(build(RUNS, 1, trades, cuts), build(RUNS, 1, trades))


def test_trades_by_hand():
    """Session 1, rows at E = 1000 (run start), 1100, 1200, 1200, 1300, 1250 (E went back), 1400."""
    rows = [(0, 1, 100 + 10 * i, 109 + 10 * i, e, B, A) for i, e in enumerate((1000, 1100, 1200, 1200, 1300, 1250, 1400))]
    trades = [(1, 1000, 9.0, False),     # at E of the run start: before the first interval, not counted
              (1, 1050, 0.5, False), (1, 1100, 0.25, True),    # row 1; a trade exactly at E(n) belongs to n
              (1, 1101, 1.0, False), (1, 1200, 2.0, True),     # row 2; row 3: (1200, 1200] is empty
              (2, 1150, 7.0, False), (3, 1150, 7.0, True),     # other sessions: ignored
              (1, 1250, 3.0, False), (1, 1300, 0.125, False),  # row 4
              (1, 1260, 4.0, True),                            # inside (1200, 1300]: row 4, not row 6 again
              (1, 1350, 0.5, True)]                            # row 6: (1300, 1400], not (1250, 1400]
    f = build(rows, 1, trades)
    np.testing.assert_array_equal(f["trade_count"], [np.nan, 2, 2, 0, 3, 0, 1])
    np.testing.assert_array_equal(f["buy_qty"], [np.nan, 0.5, 1.0, 0.0, 3.125, 0.0, 0.0])
    np.testing.assert_array_equal(f["sell_qty"], [np.nan, 0.25, 2.0, 0.0, 4.0, 0.0, 0.5])
    assert f["event_ms"].tolist() == [1000, 1100, 1200, 1200, 1300, 1250, 1400]   # the column keeps the true E


def test_trades_in_intervals_directly():
    t = trades_of([(5, 10, 1.0, False), (5, 20, 2.0, True), (5, 20, 4.0, False), (6, 15, 8.0, False)])
    count, buy, sell = t.in_intervals(np.array([5, 5, 5, 6, 7]), np.array([0, 20, 15, 0, 0]),
                                      np.array([20, 10, 19, 100, 100]))
    assert count.tolist() == [3, 0, 0, 1, 0]          # (20, 10]: hi < lo, empty; session 7 has no trades
    assert buy.tolist() == [5 * LOT, 0, 0, 8 * LOT, 0] and sell.tolist() == [2 * LOT, 0, 0, 0, 0]


def test_an_interval_over_30_minutes_stops():
    rows = [(0, 1, 100, 105, 0, B, A), (0, 1, 106, 110, features.MAX_INTERVAL_MS + 1, B, A)]
    with pytest.raises(RuntimeError, match="between two rows of a run"):
        build(rows, 1)
    build([(0, 1, 100, 105, 0, B, A), (0, 1, 106, 110, features.MAX_INTERVAL_MS, B, A)], 1)


def test_levels_of_the_wrong_width_are_rejected():
    with pytest.raises(ValueError, match="10 wide"):
        features.FeatureBuilder(10).add(*fake_chunk(RUNS, 5), trades_of([]))


def test_cut_days():
    root = ["2026-01-01T22", "2026-01-01T23", "2026-01-02T00", "2026-01-02T01", "2026-01-02T23", "2026-01-03T00"]
    d1 = features.hour_ms("2026-01-01T00") // features.DAY_MS
    assert features.cut_days(root, root) == set()
    # without 2026-01-01T23: day 1 loses an hour, day 2 its first events if the receive clock was behind
    assert features.cut_days([s for s in root if s != "2026-01-01T23"], root) == {d1, d1 + 1}
    # without 2026-01-03T00: day 2's last events (received after midnight) and day 3 itself
    assert features.cut_days(root[:-1], root) == {d1 + 1, d1 + 2}
    assert features.cut_days(root[2:4], root) == {d1, d1 + 1, d1 + 2}
    assert features.day_name(d1) == "2026-01-01" and features.neighbour("2026-01-01T23", 1) == "2026-01-02T00"


# ---------------------------------------------------------------- naive reference

def naive(events, snaps, trades, depth):
    """Per applied event, by the definitions and in Python integers / fractions. A row continues the run of
    the previous row when the Python book is the same object (a sync creates a new L2Book). trades:
    [(session, T, lots, buyer_is_maker)], scanned linearly."""
    ps, qs = bookdata.PRICE_SCALE, bookdata.QTY_SCALE
    nan = float("nan")
    out = {c: [] for c in features.columns(depth)}
    st = {"book": None, "levels": None, "clock": None}
    by_session = {}
    for s in sorted(snaps, key=lambda s: s.last_update_id):
        by_session.setdefault(s.session, []).append(s)

    def hook(e, book):
        bp, bq, ap, aq = replay.top_levels(book, depth, ps, qs)
        same = book is st["book"]
        clock = max(st["clock"], e.event_ms) if same else e.event_ms
        row = {"event_ms": e.event_ms, "rx_ns": e.rx_ns, "session": e.session, "last_id": e.last_id,
               "run_start": not same,
               "bid_px": bp[0] / ps if bp[0] else nan, "bid_qty": bq[0] / qs if bp[0] else nan,
               "ask_px": ap[0] / ps if ap[0] else nan, "ask_qty": aq[0] / qs if ap[0] else nan}
        both = bp[0] and ap[0]
        row["mid"] = float(Fraction(bp[0] + ap[0], 2 * ps)) if both else nan
        row["spread_ticks"] = ap[0] - bp[0] if both else nan
        row["wmid"] = float(Fraction(ap[0] * bq[0] + bp[0] * aq[0], (bq[0] + aq[0]) * ps)) if both else nan
        for k in features.IMBALANCE_LEVELS:
            if k <= depth:
                sb, sa = sum(bq[:k]), sum(aq[:k])
                row[f"imb_{k}"] = float(Fraction(sb - sa, sb + sa)) if sb + sa else nan
        for m in range(depth):
            if same and bp[m] and ap[m] and st["levels"][0][m] and st["levels"][2][m]:
                pb0, qb0, pa0, qa0 = (x[m] for x in st["levels"])
                e_m = (bq[m] * (bp[m] >= pb0) - qb0 * (bp[m] <= pb0)
                       - aq[m] * (ap[m] <= pa0) + qa0 * (ap[m] >= pa0))
                row[f"ofi_{m + 1}"] = e_m / qs
            else:
                row[f"ofi_{m + 1}"] = nan
        if same:
            hit = [(lots, m) for s, t, lots, m in trades if s == e.session and st["clock"] < t <= clock]
            row["trade_count"] = len(hit)
            row["buy_qty"] = sum(lots for lots, m in hit if not m) / qs
            row["sell_qty"] = sum(lots for lots, m in hit if m) / qs
        else:
            row["trade_count"] = row["buy_qty"] = row["sell_qty"] = nan
        for k, v in row.items():
            out[k].append(v)
        st.update(book=book, levels=(bp, bq, ap, aq), clock=clock)

    replay.replay(events, by_session, 100, on_update=hook)
    types = {"event_ms": np.int64, "rx_ns": np.int64, "session": np.int64, "last_id": np.int64, "run_start": bool}
    return {k: np.array(v, dtype=types.get(k, np.float64)) for k, v in out.items()}


def with_event_times(events, seed):
    """E for every event: per session from its own start, steps of 0 to 137 ms, sometimes 3 ms back."""
    rng = random.Random(seed)
    out, clock = [], {}
    for e in events:
        t = clock.get(e.session, 10**12 + 10**7 * e.session)
        t += rng.choice((0, 1, 40, 100, 100, 100, 137, -3))
        clock[e.session] = t
        out.append(e._replace(event_ms=t))
    return out


def random_trades(events, seed, n=3000):
    """Trades of the streams' sessions (and of one that has no events) over their E ranges, a quarter of
    them exactly at an event's E. (session, T, lots, buyer_is_maker)."""
    rng = random.Random(seed)
    span = {}
    for e in events:
        lo, hi = span.get(e.session, (e.event_ms, e.event_ms))
        span[e.session] = (min(lo, e.event_ms), max(hi, e.event_ms))
    sessions = sorted(span)
    out = []
    for _ in range(n):
        s = rng.choice(sessions)
        if rng.random() < 0.25:
            t = rng.choice([e.event_ms for e in events if e.session == s])
        else:
            t = rng.randint(span[s][0] - 50, span[s][1] + 50)
        out.append((s, t, rng.randint(1, 2 * LOT), rng.random() < 0.5))
    out.append((999, span[sessions[0]][0] + 10, LOT, False))
    return out


def cpp_rows(events, snaps, trades, depth, kind="ladder", chunks=1):
    """features.FeatureBuilder on a C++ engine's outputs, the events split into `chunks` process() calls."""
    r = replay.cpp_replayer(kind, 100)
    sn = bookdata.snapshots_from_objects(sorted(snaps, key=lambda s: s.rx_ns))
    r.set_snapshots(sn["rx"], sn["session"], sn["last_id"], sn["offsets"], sn["side"], sn["price"], sn["qty"])
    a = bookdata.events_from_objects(events)
    o = a["offsets"]
    t = features.Trades(*(np.array(x) for x in zip(*trades)))
    b = features.FeatureBuilder(depth)
    parts, statuses = [], []
    bounds = np.linspace(0, len(events), chunks + 1).astype(int)
    for lo, hi in zip(bounds, bounds[1:]):
        out = r.process(a["rx"][lo:hi], a["session"][lo:hi], a["first_id"][lo:hi], a["last_id"][lo:hi],
                        o[lo:hi + 1] - o[lo], a["side"][o[lo]:o[hi]], a["price"][o[lo]:o[hi]], a["qty"][o[lo]:o[hi]],
                        depth=depth)
        parts.append(b.add({k: a[k][lo:hi] for k in ("rx", "session", "first_id", "last_id", "event_ms")}, out, t))
        statuses.append(out["status"])
    r.finish()
    return {k: np.concatenate([p[k] for p in parts]) for k in parts[0]}, np.concatenate(statuses)


def resync_on_the_gap_event(seed):
    """One session of the synthetic market where the event after a dropped one contains a snapshot's id:
    the gap drops the book and the snapshot resyncs it on that same event (status 0)."""
    from test_cpp_replay import objects_from_market
    from test_replay import synthetic_market

    mev, msn, _ = synthetic_market(seed, n_updates=2500)
    events, snaps = objects_from_market(mev, msn, 21, rx0=10**12)
    later = [s.last_update_id for s in snaps[1:]]
    k = next(i for i in range(5, len(events)) if any(events[i].first_id - 1 <= L < events[i].last_id for L in later)
             and events[i].first_id - 1 > snaps[0].last_update_id)
    gap_event = events[k]
    del events[k - 1]
    return events, snaps, gap_event


@needs_cpp
@pytest.mark.parametrize("seed", range(4))
def test_against_the_naive_reference(seed):
    from test_cpp_depth import random_streams

    events, snaps = random_streams(seed)
    events = with_event_times(events, seed)
    trades = random_trades(events, seed)
    for depth in (1, 5, 10, 64):
        want = naive(events, snaps, trades, depth)
        for kind, chunks in (("ladder", 1), ("ladder", 3), ("map", 2), ("ladder3", 2)):
            got, _ = cpp_rows(events, snaps, trades, depth, kind, chunks)
            assert_rows_equal(got, want)


@needs_cpp
def test_the_streams_exercise_every_case():
    """The equality above is strong only if the streams hold every case: several runs per session (gaps),
    stale events, missing levels, E going back and staying, trades at exactly E, empty intervals."""
    from test_cpp_depth import random_streams

    events, snaps = random_streams(0)
    events = with_event_times(events, 0)
    trades = random_trades(events, 0)
    f, status = cpp_rows(events, snaps, trades, 64)
    assert (status == 2).sum() > 0 and (status == 1).sum() > 0
    assert f["run_start"].sum() > 3                              # more runs than sessions
    assert np.isnan(f["ofi_64"]).all() and not np.isnan(f["ofi_1"][~f["run_start"]]).any()
    cont = ~f["run_start"]
    d = np.diff(f["event_ms"])[cont[1:]]
    assert (d < 0).any() and (d == 0).any()
    assert (f["trade_count"][cont] == 0).sum() > 0 and (f["trade_count"][cont] >= 3).sum() > 0
    at_e = {(s, t) for s, t, _, _ in trades} & set(zip(f["session"].tolist(), f["event_ms"].tolist()))
    assert len(at_e) > 100


@needs_cpp
@pytest.mark.parametrize("seed", range(3))
def test_resync_on_the_gap_event(seed):
    events, snaps, gap_event = resync_on_the_gap_event(seed)
    events = with_event_times(events, seed)
    trades = random_trades(events, seed, n=500)
    want = naive(events, snaps, trades, 5)
    got, status = cpp_rows(events, snaps, trades, 5)
    assert_rows_equal(got, want)
    i = [e.last_id for e in events].index(gap_event.last_id)
    assert status[i] == 0                                       # applied, as any other event
    row = got["last_id"].tolist().index(gap_event.last_id)
    assert got["run_start"][row] and got["run_start"].sum() == 2


# ---------------------------------------------------------------- end to end

def trade_line(rx, session, trade_id, t, qty_lots, maker):
    d = {"e": "trade", "E": t, "s": "BTCUSDT", "t": trade_id, "p": "100.00", "q": f"{qty_lots / LOT:.8f}",
         "T": t, "m": maker, "M": True}
    return f"{rx} {session} ws {json.dumps({'stream': 'btcusdt@trade', 'data': d})}"


def write_day_logs(tmp_path):
    """Session 7 from 10 s before midnight (about 30 s long), session 8 (another market, one event dropped:
    a gap) from 01:00:10, both with trades; lines go to hour files by receive time, like the recorder.
    A trade is received 0.3 ms or 300 ms after its time T, so that the trades of an interval next to an
    hour's edge sit in the hour file before or after the row's own. Returns (Parquet root, trades with
    their receive time)."""
    from test_replay import synthetic_market, write_raw_log

    ev7, sn7, _ = synthetic_market(1)
    write_raw_log(tmp_path / "s7.txt", ev7, sn7, session=7, rx0=(MIDNIGHT_MS - 10_000) * 10**6)
    ev8, sn8, _ = synthetic_market(2, first_id=500_001)
    del ev8[100]
    write_raw_log(tmp_path / "s8.txt", ev8, sn8, session=8, rx0=(MIDNIGHT_MS + 3_610_000) * 10**6)
    rng = random.Random(5)
    lines, trades = [], []
    for name, sid in (("s7.txt", 7), ("s8.txt", 8)):
        depth_lines = (tmp_path / name).read_text(encoding="utf-8").splitlines()
        lines += depth_lines
        e_ms = [json.loads(x.split(" ", 3)[3])["data"]["E"] for x in depth_lines if " ws " in x]
        for k in range(1500):
            t = rng.choice(e_ms) if k % 4 == 0 else rng.randint(e_ms[0] - 20, e_ms[-1] + 20)
            lots, maker = rng.randint(1, 3 * LOT), rng.random() < 0.5
            rx = t * 10**6 + rng.choice((300_000, 300_000_000)) + k
            trades.append((sid, t, lots, maker, rx))
            lines.append(trade_line(rx, sid, 10**6 * sid + k, t, lots, maker))
    lines.sort(key=lambda x: int(x.split(" ", 1)[0]))
    by_hour = {}
    for line in lines:
        hour = datetime.fromtimestamp(int(line.split(" ", 1)[0]) / 1e9, timezone.utc).strftime("%Y-%m-%dT%H")
        by_hour.setdefault(hour, []).append(line)
    raw, base = tmp_path / "raw", tmp_path / "parquet" / "BTCUSDT"
    raw.mkdir()
    for hour, hour_lines in by_hour.items():
        (raw / f"{hour}.log").write_text("\n".join(hour_lines) + "\n", encoding="utf-8")
        tables, bad = etl.parse_log(raw / f"{hour}.log")
        assert bad == 0
        etl.write_tables(tables, base, hour)
    return base, trades


@needs_cpp
def test_end_to_end_one_file_per_day(tmp_path, monkeypatch, capsys):
    import pyarrow.parquet as pq

    base, trades = write_day_logs(tmp_path)
    stems = replay.hour_stems(base)
    assert stems == ["2026-01-01T23", "2026-01-02T00", "2026-01-02T01"]
    out = tmp_path / "features"
    monkeypatch.setattr(sys, "argv", ["features.py", "--parquet", str(base.parent), "--out", str(out), "--depth", "5"])
    features.main()
    printed = capsys.readouterr().out
    files = sorted((out / "BTCUSDT").iterdir())
    assert [f.name for f in files] == ["2026-01-01.parquet", "2026-01-02.parquet"]    # no .tmp left

    tables = [pq.read_table(f) for f in files]
    schema = tables[0].schema
    assert schema.names == features.columns(5)
    assert str(schema.field("spread_ticks").type) == "int32" and str(schema.field("trade_count").type) == "int32"
    assert str(schema.field("ofi_1").type) == "double" and str(schema.field("run_start").type) == "bool"
    ofi = tables[0].column("ofi_1")
    assert ofi.null_count > 0 and not np.isnan(ofi.drop_null().to_numpy()).any()   # null, not NaN, on disk
    assert tables[0].column("trade_count").null_count == tables[0].column("ofi_1").null_count
    days = [t.column("event_ms").to_numpy() // features.DAY_MS for t in tables]
    assert (days[0] == MIDNIGHT_MS // features.DAY_MS - 1).all() and (days[1] == MIDNIGHT_MS // features.DAY_MS).all()

    got = {c: np.concatenate([t.column(c).to_numpy(zero_copy_only=False) for t in tables]) for c in schema.names}
    py_events = list(replay.iter_depth_events(base, stems))
    py_snaps = [s for ss in replay.load_snapshots(base, stems).values() for s in ss]
    want = naive(py_events, py_snaps, [x[:4] for x in trades], 5)
    for c in ("spread_ticks", "trade_count"):
        got[c] = got[c].astype(np.float64)
    assert_rows_equal(got, want)
    assert want["run_start"].sum() >= 3                    # session 7, session 8, resync after its gap
    # rows that need trades from the hour file before / after their own (the files are cut by rx)
    hour = 3_600 * 10**9
    clock = np.maximum.accumulate(want["event_ms"])        # one run around midnight: session 7, no gap
    sides = set()
    for i in np.flatnonzero(~want["run_start"] & (want["session"] == 7)):
        for s, t, _, _, rx in trades:
            if s == 7 and clock[i - 1] < t <= clock[i]:
                sides.add(np.sign(rx // hour - want["rx_ns"][i] // hour))
    assert sides == {-1, 0, 1}
    lines = [x for x in printed.splitlines() if x.startswith("2026-01-0")]
    assert [x.split()[0] for x in lines] == ["2026-01-01", "2026-01-02"] and all(x.endswith("written") for x in lines)


@needs_cpp
def test_a_window_that_cuts_a_day_writes_nothing_for_it(tmp_path, monkeypatch, capsys):
    base, _ = write_day_logs(tmp_path)
    out = tmp_path / "features"
    monkeypatch.setattr(sys, "argv", ["features.py", "--parquet", str(base.parent), "--out", str(out),
                                      "--from", "2026-01-01T23", "--to", "2026-01-01T23"])
    features.main()
    printed = capsys.readouterr().out
    assert "2026-01-01 " in printed and "not written: the window cuts this day" in printed
    assert not (out / "BTCUSDT").exists()


@needs_cpp
def test_rows_of_a_day_already_written_stop_the_run(tmp_path):
    """A depth event of the hour 2026-01-02T01 whose E lies in 2026-01-01, a day already written once the
    hour 2026-01-02T00 was processed, must stop the run rather than be dropped."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    base, _ = write_day_logs(tmp_path)
    p = base / "depth_events" / "2026-01-02T01.parquet"
    t = pq.read_table(p)
    e = t.column("event_ms").to_numpy().copy()
    e[-1] = MIDNIGHT_MS - 1
    pq.write_table(t.set_column(t.schema.get_field_index("event_ms"), "event_ms", pa.array(e)), p)
    written = []
    with pytest.raises(RuntimeError, match="after its file was written"):
        features.compute(base, replay.hour_stems(base), 3, lambda day, rows: written.append(day))
    assert written == [MIDNIGHT_MS // features.DAY_MS - 1]
