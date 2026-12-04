r"""features.py: order-book and trade features after every applied depth event, one Parquet file per UTC day.

Usage (PowerShell, from the repo root, after python etl.py and building cpp/):
    python features.py                                                   # every converted hour of data\parquet
    python features.py --parquet data\parquet_msi --out data\features_msi  # the always-on PC's hours
    python features.py --from 2026-11-25T00 --to 2026-11-26T23 --depth 5

What it does
  1. Replays the hours once with the C++ engine (price ladder book), one hour per process() call, and
     takes the K best levels of each side after every event (process(..., depth=K); checked against the
     Python reference by tests/test_cpp_depth.py and by crosscheck.py --depth).
  2. Keeps one row per APPLIED event (status 0). An event received while the book is not synced makes
     no row; a stale event (an old event received again) makes no row and changes nothing.
  3. Cuts the rows into runs. A run is a stretch of one session with a synced book and no sequence gap.
     Applied event n continues the run of the previous applied event p when both belong to the same
     session, no unsynced event lies between them and U(n) <= u(p) + 1 (the gap rule of the replay: a
     gap can be followed by a resync on the same event, whose status is 0 like any applied event).
  4. Computes the features with NumPy on integer ticks and lots (exact sums and comparisons). The
     features that need the previous row (OFI, trades since the previous row) are missing at the first
     row of a run.
  5. Splits the rows by the UTC day of the exchange time E and writes <out>/<SYMBOL>/<YYYY-MM-DD>.parquet.

Columns: one row per applied event; prices in USDT, quantities in BTC
  event_ms          E, the exchange's event time in ms: the research clock
  rx_ns             local receive time (PC clock): for latency models only
  session, last_id  WebSocket session and the event's last update id u (joins to depth_events)
  run_start         True at the first row of a run (sync, resync after a gap, new session)
  bid_px, bid_qty, ask_px, ask_qty   best bid and best ask
  mid               (bid_px + ask_px) / 2
  spread_ticks      ask_px - bid_px in ticks of 0.01 USDT (integer)
  wmid              weighted mid (ask_px * bid_qty + bid_px * ask_qty) / (bid_qty + ask_qty). NOT the
                    micro-price of Stoikov (2018), which is the expected future mid given the imbalance
                    and the spread, estimated from data (a model, for later)
  imb_k             (sum of bid qty - sum of ask qty) / (sum of both) over the k best levels, k = 1, 5, 10
                    (only k <= K); a missing level counts as 0
  ofi_m             order flow imbalance at level m = 1..K between the previous row of the run and this
                    one (Cont, Kukanov and Stoikov 2014 at level 1; per level as in the multi-level OFI of
                    Xu, Gould and Howison 2019), with p, q the price and quantity of the m-th best level:
                      e = qb(n) 1{pb(n) >= pb(n-1)} - qb(n-1) 1{pb(n) <= pb(n-1)}
                        - qa(n) 1{pa(n) <= pa(n-1)} + qa(n-1) 1{pa(n) >= pa(n-1)}
                    positive: buying pressure (bids added or raised, asks removed or lifted)
  trade_count, buy_qty, sell_qty     trades of the same session with trade time T in (E(n-1), E(n)];
                    buy: the buyer took liquidity (buyer_is_maker false); sell: the seller did. E(n-1)
                    and E(n) are taken as the running maximum of E in the run (the plain E as long as E
                    never goes back), so that the intervals never overlap and no trade counts twice
Missing values are NaN in memory and null in the Parquet files (DuckDB skips null in avg and count, but
not NaN). They occur in every ofi_m and trade column at run_start rows; in ofi_m also where the m-th
level is missing on either side at n or n-1; in mid, spread_ticks and wmid where a side is empty (never
seen on BTCUSDT).

Limits: the depth stream comes in 100 ms batches, so OFI is per batch and orders that appear and vanish
inside a batch are invisible. Depth events and trades have separate id sequences: their order is known
only to the millisecond (a trade at exactly E(n) belongs to event n). L2 data: no queue positions.

Days: a day is written once the replay has processed the first hour of the next day (the receive clock,
which chooses the hour files, and the exchange clock differ by seconds, not by an hour). A day is not
written when the window cuts it: when one of its hours, 23:00 of the day before or 00:00 of the day after
exists in the Parquet root but lies outside --from/--to. So a run on a narrow window never overwrites a
complete day with a partial one. The first and the last day of a recording are partial by nature and are
written. The normal use is the whole root (the default).
"""
import argparse
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

import bookdata
import replay

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
IMBALANCE_LEVELS = (1, 5, 10)
# Longest time between two rows of a run that the trade loading covers (hour files h-1, h, h+1). Inside a
# run consecutive events are at most about 40 s apart: the WebSocket keepalive closes a silent connection.
MAX_INTERVAL_MS = 30 * 60_000
LEVELS = ("top_bid_px", "top_bid_qty", "top_ask_px", "top_ask_qty")   # outputs of process(..., depth=K)
INT_COLUMNS = ("spread_ticks", "trade_count")   # NaN-able floats in memory, int32 with nulls on disk


def columns(depth):
    """The output columns in file order."""
    return (["event_ms", "rx_ns", "session", "last_id", "run_start", "bid_px", "bid_qty", "ask_px", "ask_qty",
             "mid", "spread_ticks", "wmid"]
            + [f"imb_{k}" for k in IMBALANCE_LEVELS if k <= depth]
            + [f"ofi_{m}" for m in range(1, depth + 1)]
            + ["trade_count", "buy_qty", "sell_qty"])


# ---------------------------------------------------------------- trades

class Trades:
    """Trades grouped by session and sorted by trade time T, with running sums of the buy and sell
    quantities (lots), so that the trades of a session in any interval (lo, hi] take two binary searches."""

    def __init__(self, session, trade_ms, qty_lots, buyer_is_maker):
        order = np.lexsort((trade_ms, session))            # by session, then by T (stable)
        self.session = np.asarray(session, np.int64)[order]
        self.t = np.asarray(trade_ms, np.int64)[order]
        lots = np.asarray(qty_lots, np.int64)[order]
        sell = np.asarray(buyer_is_maker, bool)[order]     # the buyer was the maker: the seller took liquidity
        self.cum_buy = np.concatenate(([0], np.cumsum(np.where(sell, 0, lots))))
        self.cum_sell = np.concatenate(([0], np.cumsum(np.where(sell, lots, 0))))

    @classmethod
    def from_hours(cls, hours):
        """Trades from read_hour() results (None for an hour without trades)."""
        parts = [h for h in hours if h is not None]
        if not parts:
            return cls(np.zeros(0, np.int64), np.zeros(0, np.int64), np.zeros(0, np.int64), np.zeros(0, bool))
        return cls(*(np.concatenate([p[c] for p in parts]) for c in ("session", "trade_ms", "lots", "buyer_is_maker")))

    @staticmethod
    def read_hour(base, stem):
        """The trades of one hour file of a Parquet root as arrays (quantities in lots), or None if the
        hour has no trades file (etl.py writes none for an empty table)."""
        import pyarrow.parquet as pq

        path = Path(base) / "trades" / f"{stem}.parquet"
        if not path.exists():
            return None
        t = pq.read_table(path, columns=["session", "trade_ms", "qty", "buyer_is_maker"])
        return {"session": t.column("session").to_numpy(), "trade_ms": t.column("trade_ms").to_numpy(),
                "lots": bookdata.to_int(t.column("qty").to_numpy(), bookdata.QTY_SCALE, f"{stem} trade qty"),
                "buyer_is_maker": t.column("buyer_is_maker").to_numpy()}

    def in_intervals(self, session, lo, hi):
        """For each row: the number of trades of its session with lo < T <= hi, and their buy and sell
        quantities in lots. An interval with hi < lo is empty."""
        count = np.zeros(len(session), np.int64)
        buy = np.zeros(len(session), np.int64)
        sell = np.zeros(len(session), np.int64)
        for s in np.unique(session):
            rows = session == s
            a = np.searchsorted(self.session, s, side="left")    # the session's trades: positions a .. b-1
            b = np.searchsorted(self.session, s, side="right")
            t = self.t[a:b]
            i = a + np.searchsorted(t, lo[rows], side="right")   # first trade with T > lo
            j = a + np.searchsorted(t, hi[rows], side="right")   # first trade with T > hi
            j = np.maximum(i, j)
            count[rows] = j - i
            buy[rows] = self.cum_buy[j] - self.cum_buy[i]
            sell[rows] = self.cum_sell[j] - self.cum_sell[i]
        return count, buy, sell


# ---------------------------------------------------------------- features of consecutive events

class FeatureBuilder:
    """Feature rows from the C++ engine's per-event outputs, one chunk of consecutive events at a time
    (one hour in replay.run_cpp). The last applied event of the open run is carried to the next chunk."""

    def __init__(self, depth):
        self.depth = depth
        self.carry = None   # the last applied event of the open run (one-element arrays), or None

    def add(self, ev, out, trades):
        """ev: the event arrays of bookdata.load_events (rx, session, first_id, last_id, event_ms) of
        consecutive events; out: the outputs of process(..., depth=self.depth) for them; trades: a Trades
        holding the trades of their intervals. Returns the rows of the applied events as {column: array}."""
        status = np.asarray(out["status"])
        applied = status == 0
        unsynced = np.cumsum(status == 1)    # number of unsynced events in this chunk up to each event
        cur = {k: np.asarray(ev[k])[applied] for k in ("session", "first_id", "last_id", "event_ms", "rx")}
        cur["unsynced"] = unsynced[applied]
        cur["clock"] = cur["event_ms"].copy()    # E, made non-decreasing inside each run (below)
        lv = [np.asarray(out[k])[applied] for k in LEVELS]
        if any(x.shape[1:] != (self.depth,) for x in lv):
            raise ValueError(f"the engine's levels are not {self.depth} wide: run process() with depth={self.depth}")

        # The carried event goes first, as if it were part of this chunk (with no unsynced event before it)
        carried = 0
        if self.carry is not None:
            carried = 1
            row, levels = self.carry
            cur = {k: np.concatenate((row[k], v)) for k, v in cur.items()}
            lv = [np.concatenate((c, x)) for c, x in zip(levels, lv)]
        n = len(cur["session"])

        # Run membership: row i continues the run of row i - 1 (the previous applied event)
        cont = np.zeros(n, bool)
        cont[1:] = ((cur["session"][1:] == cur["session"][:-1])
                    & (cur["unsynced"][1:] == cur["unsynced"][:-1])
                    & (cur["first_id"][1:] <= cur["last_id"][:-1] + 1))

        # The trade intervals use the running maximum of E inside the run: if E ever went backwards,
        # (E(n-1), E(n)] would count some trades twice; this way each trade lands in one row at most.
        starts = np.flatnonzero(~cont).tolist() + [n]
        for a, b in zip(starts, starts[1:]):
            cur["clock"][a:b] = np.maximum.accumulate(cur["clock"][a:b])

        # What the next chunk continues from: the last row, unless an unsynced event came after it
        total_unsynced = int(unsynced[-1]) if len(unsynced) else 0
        if n and cur["unsynced"][-1] == total_unsynced:
            row = {k: v[-1:] for k, v in cur.items()}
            row["unsynced"] = np.zeros(1, np.int64)
            self.carry = (row, [x[-1:] for x in lv])
        else:
            self.carry = None

        rows = self._features(cur, lv, cont, trades)
        return {k: v[carried:] for k, v in rows.items()}

    def _features(self, cur, lv, cont, trades):
        ps, qs = bookdata.PRICE_SCALE, bookdata.QTY_SCALE
        n = len(cont)
        bp, bq, ap, aq = lv                                  # n x depth, ticks and lots, 0 = no level
        pb, qb, pa, qa = bp[:, 0], bq[:, 0], ap[:, 0], aq[:, 0]
        has_bid, has_ask = pb > 0, pa > 0
        both = has_bid & has_ask
        f = {"event_ms": cur["event_ms"], "rx_ns": cur["rx"], "session": cur["session"], "last_id": cur["last_id"],
             "run_start": ~cont,
             "bid_px": np.where(has_bid, pb / ps, np.nan), "bid_qty": np.where(has_bid, qb / qs, np.nan),
             "ask_px": np.where(has_ask, pa / ps, np.nan), "ask_qty": np.where(has_ask, qa / qs, np.nan),
             "mid": np.where(both, (pb + pa) / (2 * ps), np.nan),
             "spread_ticks": np.where(both, pa - pb, np.nan)}
        wmid = np.full(n, np.nan)          # = bid + spread * qb / (qb + qa): no large products of ticks and lots
        wmid[both] = (pb[both] + (pa[both] - pb[both]) * qb[both] / (qb[both] + qa[both])) / ps
        f["wmid"] = wmid

        for k in IMBALANCE_LEVELS:
            if k > self.depth:
                continue
            sb, sa = bq[:, :k].sum(axis=1), aq[:, :k].sum(axis=1)
            imb = np.full(n, np.nan)
            ok = sb + sa > 0
            imb[ok] = (sb[ok] - sa[ok]) / (sb[ok] + sa[ok])
            f[f"imb_{k}"] = imb

        # OFI per level between row i - 1 and row i (row 0 has no previous row: cont[0] is False)
        bp0, bq0, ap0, aq0 = (np.zeros_like(x) for x in lv)
        for prev, x in zip((bp0, bq0, ap0, aq0), lv):
            prev[1:] = x[:-1]
        e = bq * (bp >= bp0) - bq0 * (bp <= bp0) - aq * (ap <= ap0) + aq0 * (ap >= ap0)
        ok = cont[:, None] & (bp > 0) & (bp0 > 0) & (ap > 0) & (ap0 > 0)
        ofi = np.where(ok, e / qs, np.nan)
        for m in range(self.depth):
            f[f"ofi_{m + 1}"] = ofi[:, m]

        # Trades of the session in (E(i-1), E(i)], E as the running maximum of the run (clock)
        hi = cur["clock"]
        lo = np.zeros_like(hi)
        lo[1:] = hi[:-1]
        long = cont & (hi - lo > MAX_INTERVAL_MS)
        if long.any():
            i = int(np.argmax(long))
            raise RuntimeError(f"session {cur['session'][i]}: {(hi[i] - lo[i]) / 1000:.0f} s between two rows of a "
                               f"run (E {lo[i]} -> {hi[i]}); the trades of that interval may not be loaded")
        count, buy, sell = trades.in_intervals(cur["session"][cont], lo[cont], hi[cont])
        f["trade_count"], f["buy_qty"], f["sell_qty"] = (np.full(n, np.nan) for _ in range(3))
        f["trade_count"][cont] = count
        f["buy_qty"][cont] = buy / qs
        f["sell_qty"][cont] = sell / qs
        return {c: f[c] for c in columns(self.depth)}


# ---------------------------------------------------------------- hours -> days

def hour_ms(stem):
    """Start of the UTC hour '2026-11-25T22' in ms."""
    return int(datetime.strptime(stem, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc).timestamp()) * 1000


def neighbour(stem, hours):
    return (datetime.strptime(stem, "%Y-%m-%dT%H") + timedelta(hours=hours)).strftime("%Y-%m-%dT%H")


def day_name(day):
    return datetime.fromtimestamp(day * 86_400, timezone.utc).strftime("%Y-%m-%d")


def cut_days(window, root):
    """The days that the window cuts: an hour of the day, 23:00 of the day before or 00:00 of the day after
    exists in the root but is not in the window. Their rows are incomplete: not written."""
    out = set()
    for stem in set(root) - set(window):
        t = hour_ms(stem)
        day = t // DAY_MS
        out.add(day)
        if t % DAY_MS == 23 * HOUR_MS:
            out.add(day + 1)       # receive clock behind the exchange: rows of the next day in this file
        if t % DAY_MS == 0:
            out.add(day - 1)       # the last rows of the day before arrive after midnight
    return out


def compute(base, stems, depth, on_day):
    """Replay the hours `stems` of the Parquet root `base` once and call on_day(day, rows) for every UTC
    day of E (day = days since 1970-01-01), in order, once the day is complete: after the first hour of
    the next day has been processed, or at the end."""
    builder = FeatureBuilder(depth)
    pending = {}      # day -> [rows of a chunk]
    done = set()
    cache = {}        # stem -> the trade arrays of that hour (each file is read once)

    def trades_around(stem):
        """The trades of the hour files stem - 1, stem and stem + 1: files are cut by receive time, so the
        trades of an interval near the hour's edges can sit in the neighbouring file."""
        hours = [neighbour(stem, -1), stem, neighbour(stem, 1)]
        for h in hours:
            if h not in cache:
                cache[h] = Trades.read_hour(base, h)
        for h in [h for h in cache if h not in hours]:
            del cache[h]
        return Trades.from_hours([cache[h] for h in hours])

    def flush(day):
        rows = pending.pop(day)
        done.add(day)
        on_day(day, {k: np.concatenate([r[k] for r in rows]) for k in rows[0]})

    def on_events(stem, ev, out):
        rows = builder.add(ev, out, trades_around(stem))
        day_of = rows["event_ms"] // DAY_MS
        for day in np.unique(day_of).tolist():
            if day in done:
                raise RuntimeError(f"{stem}: rows of {day_name(day)} after its file was written "
                                   "(receive and exchange clocks an hour apart?)")
            sel = day_of == day
            pending.setdefault(day, []).append({k: v[sel] for k, v in rows.items()})
        for day in sorted(pending):
            if (day + 1) * DAY_MS <= hour_ms(stem):     # this hour starts at or after the day's end
                flush(day)

    replay.run_cpp(base, stems, top_n=1, book="ladder", on_events=on_events, depth=depth)
    for day in sorted(pending):
        flush(day)


# ---------------------------------------------------------------- output

def write_day(out_dir, day, rows):
    """<out_dir>/<YYYY-MM-DD>.parquet via a temp file; NaN becomes null."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    arrays = {}
    for name, x in rows.items():
        if name in INT_COLUMNS:
            missing = np.isnan(x)
            arrays[name] = pa.array(np.where(missing, 0, x).astype(np.int32), mask=missing)
        elif x.dtype.kind == "f":
            arrays[name] = pa.array(x, mask=np.isnan(x))
        else:
            arrays[name] = pa.array(x)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{day_name(day)}.parquet"
    tmp = out_dir / f"{day_name(day)}.parquet.tmp"
    pq.write_table(pa.table(arrays), tmp, compression="zstd")
    tmp.replace(path)
    return path


def day_stats(rows, depth):
    """The numbers printed for a day."""
    sp = rows["spread_ticks"][~np.isnan(rows["spread_ticks"])]
    ofi_null = [int(np.isnan(rows[f"ofi_{m}"]).sum()) for m in range(1, depth + 1)]

    def share(cond):
        return 100 * cond.sum() / len(sp) if len(sp) else float("nan")

    return dict(rows=len(rows["event_ms"]), runs=int(rows["run_start"].sum()),
                ofi_null=(min(ofi_null), max(ofi_null)), trade_null=int(np.isnan(rows["trade_count"]).sum()),
                book_null=int(np.isnan(rows["mid"]).sum()),
                s1=share(sp == 1), s2=share(sp == 2), s3=share(sp >= 3), crossed=int((sp <= 0).sum()),
                max_spread=int(sp.max()) if len(sp) else 0,
                trades=int(np.nansum(rows["trade_count"])), buy=float(np.nansum(rows["buy_qty"])),
                sell=float(np.nansum(rows["sell_qty"])))


HEADER = (f"{'day':10} {'rows':>9} {'runs':>4} {'null ofi':>11} {'null trd':>8} {'null book':>9} "
          f"{'spread 1 tick':>13} {'2 ticks':>7} {'3+':>6} {'max':>4} {'crossed':>7} {'trades':>10} "
          f"{'buy BTC':>10} {'sell BTC':>10}  file")   # file: written, or why not


def report_line(day, st, note):
    lo, hi = st["ofi_null"]
    return (f"{day_name(day):10} {st['rows']:>9,} {st['runs']:>4} {f'{lo:,}..{hi:,}':>11} {st['trade_null']:>8,} "
            f"{st['book_null']:>9,} {st['s1']:>12.2f}% {st['s2']:>6.2f}% {st['s3']:>5.2f}% {st['max_spread']:>4} "
            f"{st['crossed']:>7} {st['trades']:>10,} {st['buy']:>10,.2f} {st['sell']:>10,.2f}  {note}")


def main():
    ap = argparse.ArgumentParser(description="Order-book and trade features per applied depth event, "
                                             "one Parquet file per UTC day")
    ap.add_argument("--symbol", default="BTCUSDT")
    ap.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    ap.add_argument("--out", type=Path, default=Path("data/features"))
    ap.add_argument("--depth", type=int, default=10, help="levels per side: OFI at levels 1..depth (default 10)")
    replay.add_window_args(ap)
    a = ap.parse_args()
    if a.depth < 1:
        ap.error("--depth must be at least 1")
    base, out_dir = a.parquet / a.symbol, a.out / a.symbol
    stems = replay.hour_stems(base, a.max_files, a.first, a.last)
    if not stems:
        print(f"no Parquet files for these hours in {base / 'depth_events'} (run python etl.py first)")
        return
    cut = cut_days(stems, replay.hour_stems(base))
    print(f"{base}: hours {stems[0]} .. {stems[-1]} ({len(stems)} files), depth {a.depth} -> {out_dir}\n")
    print(HEADER)
    t0 = time.time()

    def on_day(day, rows):
        if day in cut:
            note = "not written: the window cuts this day"
        else:
            write_day(out_dir, day, rows)
            note = "written"
        print(report_line(day, day_stats(rows, a.depth), note))

    compute(base, stems, a.depth, on_day)
    print(f"""
rows        applied depth events (synced book); runs: rows that start a run (sync, resync, new session)
null ofi    rows where ofi_m is null, lowest .. highest over m = 1..{a.depth} (run starts, missing levels)
null trd    rows without trade columns (run starts); null book: rows without a mid (a side empty)
spread      share of rows with a spread of 1, 2, 3 or more ticks (0.01 USDT); crossed: spread <= 0
trades      trades assigned to the rows (trades before a run's first row are not counted)
days are UTC days of the exchange time E
wall time {time.time() - t0:.1f} s""")


if __name__ == "__main__":
    main()
