"""Tests for check_trades.py on the two synthetic sessions of test_features.write_day_logs (one across
midnight, one with a sequence gap and a resync, trades before, inside, between and after the runs) plus a
session that has trades but no row. The feature files are written from the naive per-event reference of
test_features (no C++ needed); every trade is also classified here in Python."""
import sys
from collections import Counter
from datetime import datetime, timezone

import numpy as np
import pytest

import check_trades
import etl
import features
import replay
from test_features import naive, write_day_logs


def build(tmp_path):
    """Parquet root with trades, feature files (depth 3) of all its hours, and 3 trades of session 99,
    which has no depth event. Returns (Parquet root, features root, all trades, feature rows)."""
    base, trades = write_day_logs(tmp_path)
    stems = replay.hour_stems(base)
    events = list(replay.iter_depth_events(base, stems))
    snaps = [s for ss in replay.load_snapshots(base, stems).values() for s in ss]
    rows = naive(events, snaps, [x[:4] for x in trades], 3)
    feats = tmp_path / "features" / "BTCUSDT"
    day_of = rows["event_ms"] // features.DAY_MS
    for day in np.unique(day_of):
        features.write_day(feats, int(day), {k: v[day_of == day] for k, v in rows.items()})
    t0 = features.hour_ms("2026-01-02T05")
    extra = [(99, t0 + 1000 * k, 10**7, k == 1, (t0 + 1000 * k) * 10**6 + 5) for k in range(3)]
    tables = {name: {col: [] for col, _ in cols} for name, cols in etl.SCHEMAS.items()}
    for s, t, lots, maker, rx in extra:
        for col, val in zip(("rx_ns", "session", "event_ms", "trade_id", "price", "qty", "trade_ms", "buyer_is_maker"),
                            (rx, s, t, t, 100.0, lots / 10**8, t, maker)):
            tables["trades"][col].append(val)
    etl.write_tables(tables, base, "2026-01-02T05")
    return base, feats, trades + extra, rows


def classify(rows, trades):
    """The expected table of check_trades.accounting, from the feature rows and the trades."""
    runs = {}                                   # session -> [[E of the first row, largest E], ...]
    for s, e, start in zip(rows["session"].tolist(), rows["event_ms"].tolist(), rows["run_start"].tolist()):
        if start:
            runs.setdefault(s, []).append([e, e])
        else:
            runs[s][-1][1] = max(runs[s][-1][1], e)
    out = {}
    for s, t, _, _, rx in trades:
        day = datetime.fromtimestamp(rx // 10**9, timezone.utc).strftime("%Y-%m-%d")
        rs = runs.get(s)
        if rs is None:
            c = "never_synced"
        elif any(a < t <= b for a, b in rs):
            c = "assigned"
        elif t <= rs[0][0]:
            c = "before_first"
        elif t > max(b for _, b in rs):
            c = "after_last"
        else:
            c = "between_runs"
        out.setdefault(day, Counter())[c] += 1
    return [(day, sum(c.values()), *(c[k] for k in check_trades.CATEGORIES)) for day, c in sorted(out.items())]


def test_every_category_against_a_python_count(tmp_path):
    base, feats, trades, rows = build(tmp_path)
    got, counted = check_trades.accounting(check_trades.connect(base, feats))
    assert got == classify(rows, trades)
    total = [sum(r[i] for r in got) for i in range(1, 7)]
    assert total[0] == len(trades)
    assert total[1] == counted == np.nansum(rows["trade_count"])      # assigned = what features counted
    # every category occurs: session 8's gap leaves trades between its runs, session 99 has no row
    assert all(x > 0 for x in total[1:]) and total[2] == 3
    assert [r[0] for r in got] == ["2026-01-01", "2026-01-02"]
    worst = check_trades.worst_sessions(check_trades.connect(base, feats), base)
    lost = {r[0]: r[7] for r in worst}
    assert set(lost) == {7, 8, 99} and lost[99] == 3 and sum(lost.values()) == total[0] - total[1]
    s99 = next(r for r in worst if r[0] == 99)
    assert s99[1:6] == (None, None, 0, None, None) and s99[6] == 3        # no depth event, no row
    s8 = next(r for r in worst if r[0] == 8)
    n8 = sum(1 for e in replay.iter_depth_events(base, replay.hour_stems(base)) if e.session == 8)
    assert s8[2] == n8 and s8[3] == np.sum(rows["session"] == 8) and s8[4] >= 0 and 25 < s8[5] < 35


def test_main_says_equal_then_detects_a_changed_count(tmp_path, monkeypatch, capsys):
    import pyarrow as pa
    import pyarrow.parquet as pq

    base, feats, _, _ = build(tmp_path)
    monkeypatch.setattr(sys, "argv", ["check_trades.py", "--parquet", str(base.parent), "--features", str(feats.parent)])
    with pytest.raises(SystemExit) as e:
        check_trades.main()
    out = capsys.readouterr().out
    assert e.value.code == 0 and out.rstrip().endswith(": equal")
    assert [x.split()[0] for x in out.splitlines() if x.startswith(("2026-", "total"))] == ["2026-01-01", "2026-01-02", "total"]

    path = feats / "2026-01-02.parquet"                  # one more trade in one row: no longer equal
    t = pq.read_table(path)
    tc = t.column("trade_count").to_pylist()
    i = next(k for k, v in enumerate(tc) if v is not None)
    tc[i] += 1
    pq.write_table(t.set_column(t.schema.get_field_index("trade_count"), "trade_count", pa.array(tc, pa.int32())), path)
    with pytest.raises(SystemExit) as e:
        check_trades.main()
    assert e.value.code == 1 and capsys.readouterr().out.rstrip().endswith(": DIFFERENT")


def test_runs_per_session_by_hand(tmp_path):
    """Update ids of sessions 1 and 2 interleave (runs must be numbered within each session); session 3
    is a run of a single row, whose interval (E, E] is empty: a trade at exactly that E comes before the
    first row, not after the last one; session 4 has trades and no row."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    base_ms = features.hour_ms("2026-01-03T00")
    rows = [  # session, last_id, E, run_start, trade_count
        (1, 10, 1000, True, None), (1, 30, 1300, False, 2), (1, 50, 2000, True, None), (1, 70, 2300, False, 1),
        (2, 20, 1100, True, None), (2, 40, 1500, False, 0), (2, 60, 1700, False, 1),
        (3, 80, 3000, True, None)]
    feats = tmp_path / "features"
    feats.mkdir()
    s, u, e, start, tc = zip(*rows)
    pq.write_table(pa.table({"session": pa.array(s, pa.int64()), "last_id": pa.array(u, pa.int64()),
                             "event_ms": pa.array([base_ms + x for x in e], pa.int64()),
                             "rx_ns": pa.array([(base_ms + x) * 10**6 for x in e], pa.int64()), "run_start": pa.array(start),
                             "trade_count": pa.array(tc, pa.int32())}), feats / "2026-01-03.parquet")
    trades = [(1, 900), (1, 1000), (1, 1200), (1, 1300), (1, 1600), (1, 2000), (1, 2300), (1, 2400),
              (2, 1100), (2, 1700), (3, 3000), (4, 1000)]
    (tmp_path / "parquet" / "trades").mkdir(parents=True)
    pq.write_table(pa.table({"rx_ns": pa.array([(base_ms + t) * 10**6 + 7 for _, t in trades], pa.int64()),
                             "session": pa.array([x for x, _ in trades], pa.int64()),
                             "trade_ms": pa.array([base_ms + t for _, t in trades], pa.int64())}),
                   tmp_path / "parquet" / "trades" / "2026-01-03T00.parquet")
    con = check_trades.connect(tmp_path / "parquet", feats)
    got, counted = check_trades.accounting(con)
    # assigned: 1200, 1300, 2300 (session 1), 1700 (session 2); never synced: session 4; before the first
    # row: 900, 1000, 1100 (session 2), 3000 (session 3); between the runs: 1600, 2000; after the last: 2400
    assert got == [("2026-01-03", 12, 4, 1, 4, 2, 1)] and counted == 4
