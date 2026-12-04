r"""check_trades.py: account for every trade against the feature files written by features.py.

Usage (PowerShell, from the repo root, after python features.py):
    python check_trades.py                                                      # data\parquet, data\features
    python check_trades.py --parquet data\parquet_msi --features data\features_msi

Each trade of the Parquet root is placed against the runs of its own session in the feature files. A run
starts at a row with run_start and lasts until the next such row of the session (rows in update-id
order); it covers the trade times T in (E of its first row, largest E of the run]. A trade is
  assigned       inside a run: features.py counted it in one row of that run
  before_first   at or before the first row of its session (the book was not synced yet)
  between_runs   after a run of its session and at or before the next one (a sequence gap, then a resync)
  after_last     after the last row of its session
  never_synced   in a session that has no row at all
The counts are per UTC day of the receive time, the day of the hour files (as days.py counts trades).
The assigned trades must add up exactly to the sum of trade_count in the feature files: the last line
says equal or DIFFERENT (exit code 1). The feature files must come from the same Parquet root and cover
all its hours (the default run of features.py), or the trades of the missing hours look never synced.
"""
import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

CATEGORIES = ("assigned", "never_synced", "before_first", "between_runs", "after_last")


def connect(parquet_base, features_base):
    """A DuckDB connection with the views feat (feature rows), runs (per session and run: E of the first
    row e0, largest E e1), s (first e0 and last e1 per session) and m (every trade with its day and whether
    it lies inside a run)."""
    con = duckdb.connect()
    root = Path(parquet_base).as_posix()
    feats = Path(features_base).as_posix()
    con.sql(f"""CREATE VIEW feat AS SELECT session, last_id, event_ms, rx_ns, run_start, trade_count
                FROM read_parquet('{feats}/*.parquet')""")
    # run number within the session: how many run_start rows up to this row, in update-id order
    con.sql("""CREATE VIEW runs AS
               SELECT session, run, arg_min(event_ms, last_id) AS e0, max(event_ms) AS e1
               FROM (SELECT *, sum(run_start::INT) OVER (PARTITION BY session ORDER BY last_id) AS run FROM feat)
               GROUP BY session, run""")
    con.sql("CREATE VIEW s AS SELECT session, min(e0) AS first_e0, max(e1) AS last_e1 FROM runs GROUP BY session")
    con.sql(f"""CREATE VIEW m AS
                SELECT t.session, t.trade_ms, make_timestamp(t.rx_ns // 1000)::DATE AS day,
                       EXISTS (SELECT 1 FROM runs r WHERE r.session = t.session
                               AND t.trade_ms > r.e0 AND t.trade_ms <= r.e1) AS assigned
                FROM read_parquet('{root}/trades/*.parquet') t""")
    return con


def accounting(con):
    """([(day, trades, assigned, never_synced, before_first, between_runs, after_last)], sum of trade_count
    in the feature files)."""
    rows = con.sql("""
        SELECT day, count(*),
               count(*) FILTER (WHERE assigned),
               count(*) FILTER (WHERE NOT assigned AND s.session IS NULL),
               count(*) FILTER (WHERE NOT assigned AND m.trade_ms <= s.first_e0),
               count(*) FILTER (WHERE NOT assigned AND m.trade_ms > s.first_e0 AND m.trade_ms <= s.last_e1),
               count(*) FILTER (WHERE NOT assigned AND m.trade_ms > s.last_e1)
        FROM m LEFT JOIN s USING (session) GROUP BY day ORDER BY day""").fetchall()
    counted = con.sql("SELECT coalesce(sum(trade_count), 0) FROM feat").fetchall()[0][0]
    return [(str(r[0]), *r[1:]) for r in rows], int(counted)


def worst_sessions(con, parquet_base, n=10):
    """The n sessions with the most trades not assigned: (session, first depth event rx, depth events,
    rows, seconds from the first depth event to the first row, seconds between the first and the last
    depth event, trades, trades not assigned). None where the session has no depth event or no row."""
    return con.sql(f"""
        WITH d AS (SELECT session, min(rx_ns) AS a, max(rx_ns) AS b, count(*) AS depth_events
                   FROM read_parquet('{Path(parquet_base).as_posix()}/depth_events/*.parquet') GROUP BY session),
        fr AS (SELECT session, min(rx_ns) AS rx0, count(*) AS n_rows FROM feat GROUP BY session),
        na AS (SELECT session, count(*) AS trades, count(*) FILTER (WHERE NOT assigned) AS lost FROM m GROUP BY session)
        SELECT na.session, d.a, d.depth_events, coalesce(fr.n_rows, 0), (fr.rx0 - d.a) / 1e9, (d.b - d.a) / 1e9,
               na.trades, na.lost
        FROM na LEFT JOIN d USING (session) LEFT JOIN fr USING (session)
        WHERE na.lost > 0 ORDER BY na.lost DESC, na.session LIMIT {int(n)}""").fetchall()


def utc(rx_ns):
    return datetime.fromtimestamp(rx_ns / 1e9, timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if rx_ns is not None else "-"


def main():
    ap = argparse.ArgumentParser(description="Account for every trade against the feature files")
    ap.add_argument("--symbol", default="BTCUSDT")
    ap.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    ap.add_argument("--features", type=Path, default=Path("data/features"))
    a = ap.parse_args()
    base, feats = a.parquet / a.symbol, a.features / a.symbol
    con = connect(base, feats)
    rows, counted = accounting(con)
    print(f"trades of {base} against the runs of {feats}\n")
    print(f"{'day':10} {'trades':>11} " + " ".join(f"{c:>12}" for c in CATEGORIES))
    for day, n, *cats in rows:
        print(f"{day:10} {n:>11,} " + " ".join(f"{c:>12,}" for c in cats))
    totals = [sum(r[i] for r in rows) for i in range(1, 7)]
    print(f"{'total':10} {totals[0]:>11,} " + " ".join(f"{c:>12,}" for c in totals[1:]))
    print("\nsessions with the most trades not assigned (receive times, UTC)")
    print(f"{'session':>10} {'first depth event':>19} {'depth events':>12} {'rows':>9} {'sync after s':>12} "
          f"{'length s':>9} {'trades':>9} {'not assigned':>12}")
    for sid, a0, n_depth, n_rows, sync_s, length_s, n_trades, lost in worst_sessions(con, base):
        print(f"{sid:>10} {utc(a0):>19} {n_depth or 0:>12,} {n_rows:>9,} "
              f"{f'{sync_s:.1f}' if sync_s is not None else '-':>12} {f'{length_s:.1f}' if length_s is not None else '-':>9} "
              f"{n_trades:>9,} {lost:>12,}")
    ok = totals[1] == counted
    print(f"""
days are UTC days of the receive time; assigned: T inside a run of its session (E of the run's first row,
largest E of the run]; never_synced: the session has no row; before_first / after_last: before the first or
after the last row of its session; between_runs: between two runs (a sequence gap and its resync)
sync after s: from the session's first depth event to its first row; length s: first to last depth event
assigned {totals[1]:,}, sum of trade_count in the feature files {counted:,}: {'equal' if ok else 'DIFFERENT'}""")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
