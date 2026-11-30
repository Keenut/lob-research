"""The k best levels of each side after every event, process(..., depth=k), for every C++ engine
against the Python reference book (L2Book.top, through replay.top_levels): on the scenarios and the
random multi-session streams of test_cpp_replay.py, by hand on a tiny book, and end to end through
Parquet. Also: depth 1 is the top of book, depth 0 returns what process() returned before, the levels
carry over between process() calls, and E (event_ms) reaches the arrays.
Skipped when the C++ module has not been built."""
import random

import numpy as np
import pytest

import bookdata
import etl
import replay
from replay import Snapshot
from test_cpp_replay import KINDS, objects_from_market, scenarios
from test_replay import BASE, ev, synthetic_market, write_raw_log

lobcpp = pytest.importorskip("lobcpp")

LEVELS = ("top_bid_px", "top_bid_qty", "top_ask_px", "top_ask_qty")   # the order of replay.top_levels()
TOP_OF_BOOK = ("bid_px", "bid_qty", "ask_px", "ask_qty")


def by_session(snaps):
    out = {}
    for s in sorted(snaps, key=lambda s: s.last_update_id):
        out.setdefault(s.session, []).append(s)
    return out


def python_levels(events, snaps, depth, top_n=100):
    """Python reference: the depth best levels of each side after every event (zeros while the book is
    not synced), as four n x depth integer arrays in the order of LEVELS."""
    rows = []

    def hook(e, book):
        rows.append(replay.top_levels(book, depth, bookdata.PRICE_SCALE, bookdata.QTY_SCALE))

    replay.replay(events, by_session(snaps), top_n, on_event=hook)
    return [np.array([r[k] for r in rows], np.int64).reshape(len(rows), depth) for k in range(4)]


def cpp_outputs(events, snaps, kind, depth, chunks=1, top_n=100):
    """A C++ engine on the same objects, the events split into `chunks` consecutive process() calls.
    Returns (engine, the per-event outputs of all calls concatenated)."""
    r = replay.cpp_replayer(kind, top_n)
    sn = bookdata.snapshots_from_objects(sorted(snaps, key=lambda s: s.rx_ns))   # receive order
    r.set_snapshots(sn["rx"], sn["session"], sn["last_id"], sn["offsets"], sn["side"], sn["price"], sn["qty"])
    a = bookdata.events_from_objects(events)
    o = a["offsets"]
    bounds = np.linspace(0, len(events), chunks + 1).astype(int)
    outs = []
    for lo, hi in zip(bounds, bounds[1:]):
        outs.append(r.process(a["rx"][lo:hi], a["session"][lo:hi], a["first_id"][lo:hi], a["last_id"][lo:hi],
                              o[lo:hi + 1] - o[lo], a["side"][o[lo]:o[hi]], a["price"][o[lo]:o[hi]],
                              a["qty"][o[lo]:o[hi]], depth=depth))
    r.finish()
    return r, {k: np.concatenate([x[k] for x in outs]) for k in outs[0]}


def assert_levels_same(events, snaps, depth, chunks=1):
    want = python_levels(events, snaps, depth)
    assert want[0].shape == (len(events), depth)
    for kind in KINDS:
        _, out = cpp_outputs(events, snaps, kind, depth, chunks)
        for name, w in zip(LEVELS, want):
            assert out[name].shape == (len(events), depth), (kind, name)
            np.testing.assert_array_equal(out[name], w, err_msg=f"{kind} {name} depth {depth} chunks {chunks}")


def random_streams(seed):
    """Three sessions of the synthetic market, as in test_cpp_replay.test_random_streams_identical: gaps,
    stale events, snapshots cut to a few levels per side, a falsified snapshot, an unusable one."""
    rng = random.Random(seed)
    all_events, all_snaps = [], []
    for k, session in enumerate((11, 12, 13)):
        mev, msn, _ = synthetic_market(seed * 10 + k, n_updates=2500, first_id=1001 + k * 10**6)
        events, snaps = objects_from_market(mev, msn, session, rx0=10**12 * (k + 1),
                                            depth=rng.choice((None, 12, 20)), corrupt=rng.randrange(len(msn)))
        if rng.random() < 0.7:                    # a gap: drop one event in the middle
            del events[rng.randrange(len(events) // 4, len(events) // 2)]
        if rng.random() < 0.7:                    # a stale event: an old event received again
            j = rng.randrange(5, len(events) - 5)
            events.insert(j + 3, events[j])
        all_events += events
        all_snaps += snaps
    all_snaps.append(Snapshot(1, 11, 5, {99.9: 1.0}, {100.1: 1.0}))   # older than the stream: unusable
    return all_events, all_snaps


# ---------------------------------------------------------------- against the Python reference

@pytest.mark.parametrize("name,events,snaps", list(scenarios()), ids=lambda x: x if isinstance(x, str) else "")
def test_scenarios(name, events, snaps):
    for depth in (1, 2, 5):
        assert_levels_same(events, snaps, depth)


@pytest.mark.parametrize("seed", range(4))
def test_random_streams(seed):
    """The synthetic market has 50 prices per side: depth 7 fills the rows, depth 64 never does (zero
    padding), and the snapshots cut to 12 or 20 levels make the book thinner after a resync."""
    events, snaps = random_streams(seed)
    for depth, chunks in ((1, 1), (7, 3), (64, 2)):
        assert_levels_same(events, snaps, depth, chunks)


def test_the_streams_exercise_padding_unsynced_rows_and_the_ladder_map():
    """The equality above is strong only if the streams contain unsynced events, rows shorter than the
    depth, and levels that the 8-slot ladder keeps in its std::map (so that the walk over the best levels
    goes from the array into the map)."""
    events, snaps = random_streams(0)
    r, out = cpp_outputs(events, snaps, "ladder3", 64)
    unsynced = out["status"] == 1
    assert unsynced.sum() > 0 and (out["top_bid_px"][unsynced] == 0).all() and (out["top_ask_px"][unsynced] == 0).all()
    synced = ~unsynced
    n_bids = (out["top_bid_px"][synced] != 0).sum(axis=1)
    assert n_bids.min() >= 1 and n_bids.max() < 64              # every synced row has levels, none is full
    assert (out["top_bid_qty"][synced] != 0).sum() == (out["top_bid_px"][synced] != 0).sum()
    assert r.ladder_stats()["deep_sets"] > 0 and n_bids.max() > 8   # more levels than the 8 slots


# ---------------------------------------------------------------- by hand

def test_tiny_book_by_hand():
    """BASE: bids 99.0 and 98.0, ask 101.0 (1.0 each), L = 99. Event 1 (u = 95 <= L) comes before the
    snapshot: not synced, zeros. Event 2 syncs and adds a bid at 97.0; event 3 removes the bid at 99.0
    and adds an ask at 102.5; event 4 is stale (u <= 110): the book is unchanged."""
    events = [ev(90, 95), ev(100, 105, bids=[(97.0, 2.0)]),
              ev(106, 110, bids=[(99.0, 0.0)], asks=[(102.5, 0.5)]), ev(108, 110, bids=[(99.0, 7.0)])]
    lot = 10**8
    want = {
        "top_bid_px": [[0, 0, 0, 0], [9900, 9800, 9700, 0], [9800, 9700, 0, 0], [9800, 9700, 0, 0]],
        "top_bid_qty": [[0, 0, 0, 0], [lot, lot, 2 * lot, 0], [lot, 2 * lot, 0, 0], [lot, 2 * lot, 0, 0]],
        "top_ask_px": [[0, 0, 0, 0], [10100, 0, 0, 0], [10100, 10250, 0, 0], [10100, 10250, 0, 0]],
        "top_ask_qty": [[0, 0, 0, 0], [lot, 0, 0, 0], [lot, lot // 2, 0, 0], [lot, lot // 2, 0, 0]],
    }
    for kind in KINDS:
        _, out = cpp_outputs(events, [BASE], kind, 4)
        assert out["status"].tolist() == [1, 0, 0, 2], kind
        for name, rows in want.items():
            assert out[name].tolist() == rows, (kind, name)
    assert [w.tolist() for w in python_levels(events, [BASE], 4)] == list(want.values())


# ---------------------------------------------------------------- the other outputs stay as they were

def test_depth_one_is_the_top_of_book():
    events, snaps = random_streams(1)
    for kind in KINDS:
        _, out = cpp_outputs(events, snaps, kind, 1)
        for level, top in zip(LEVELS, TOP_OF_BOOK):
            np.testing.assert_array_equal(out[level][:, 0], out[top], err_msg=f"{kind} {level}")


def test_depth_zero_returns_the_previous_outputs_and_depth_changes_no_result():
    events, snaps = random_streams(2)
    for kind in KINDS:
        r0, plain = cpp_outputs(events, snaps, kind, 0)
        r5, deep = cpp_outputs(events, snaps, kind, 5)
        assert set(plain) == {"status", *TOP_OF_BOOK}, kind
        assert set(deep) == set(plain) | set(LEVELS), kind
        for k in plain:
            np.testing.assert_array_equal(deep[k], plain[k], err_msg=f"{kind} {k}")
        assert r5.sessions() == r0.sessions(), kind


def test_negative_depth_is_rejected():
    r = lobcpp.VecReplayer(10)
    z = np.zeros(0, np.int64)
    with pytest.raises(TypeError):
        r.process(z, z, z, z, np.zeros(1, np.int64), np.zeros(0, np.int8), z, z, depth=-1)


# ---------------------------------------------------------------- end to end through Parquet

def test_parquet_end_to_end_levels_and_event_time(tmp_path):
    """Raw log -> etl.py -> Parquet -> replay.run_cpp(depth=6) hour by hour == the Python reference on
    replay.iter_depth_events; bookdata.load_events and iter_depth_events both carry E, which
    write_raw_log() sets to rx // 1e6 (ms)."""
    events, snaps, _ = synthetic_market(6, n_updates=3000)
    raw = tmp_path / "raw"
    raw.mkdir()
    half = len(events) // 2
    rx = write_raw_log(raw / "2026-01-01T00.log", events[:half], [s for s in snaps if s[0] <= events[half - 1][1]],
                       session=7, rx0=10**18)
    write_raw_log(raw / "2026-01-01T01.log", events[half:], [s for s in snaps if s[0] > events[half - 1][1]],
                  session=7, rx0=rx)
    base = tmp_path / "parquet"
    for f in etl.raw_files(raw):
        tables, bad = etl.parse_log(f)
        assert bad == 0
        etl.write_tables(tables, base, etl.hour_of(f))
    stems = replay.hour_stems(base)
    assert len(stems) == 2

    py_events = list(replay.iter_depth_events(base, stems))
    assert [e.event_ms for e in py_events] == [e.rx_ns // 1_000_000 for e in py_events]
    arrays = [bookdata.load_events(base, s) for s in stems]
    event_ms = np.concatenate([a["event_ms"] for a in arrays])
    assert event_ms.dtype == np.int64 and event_ms.tolist() == [e.event_ms for e in py_events]
    # both ways to the arrays (Parquet hour by hour, DepthEvent objects) give the same arrays
    from_objects = bookdata.events_from_objects(py_events)
    for k in ("rx", "session", "first_id", "last_id", "event_ms", "side", "price", "qty"):
        np.testing.assert_array_equal(from_objects[k], np.concatenate([a[k] for a in arrays]), err_msg=k)
    np.testing.assert_array_equal(np.diff(from_objects["offsets"]), np.concatenate([np.diff(a["offsets"]) for a in arrays]))

    want = python_levels(py_events, [s for ss in replay.load_snapshots(base, stems).values() for s in ss], 6)
    for kind in KINDS:
        outs = []
        replay.run_cpp(base, stems, 100, kind, on_events=lambda stem, a, out: outs.append(out), depth=6)
        for name, w in zip(LEVELS, want):
            np.testing.assert_array_equal(np.concatenate([o[name] for o in outs]), w, err_msg=f"{kind} {name}")
    assert (want[0][:, 0] != 0).mean() > 0.9         # the session syncs early: most rows have a book
