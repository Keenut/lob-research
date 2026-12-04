# lob-research

Research platform for the Binance spot limit order book (BTCUSDT): a raw market-data recorder,
an ETL to Parquet, a Python reference L2 order book validated against exchange snapshots, a C++
book and replay engine checked against that reference, and clock-corrected latency measurement.

**Status: in progress.** Data capture, the Python reference book, the C++ engine and the
clock/latency analysis are done. The microstructure research has started: the C++ engine gives the
k best levels of each side after every event, and `features.py` turns them and the trades into the
first features (spread, depth imbalance, order flow imbalance per level, trade flow), one row per
event and one file per day. First result: the order flow at the best quotes explains about half of the
variance of 10-second mid-price changes on the laptop's full days. The trading simulator is planned.

Unless a section names another window, the numbers below were measured on the 24 UTC hour files
`2026-11-24T23` to `2026-11-25T22`. All of them come from the reports in [`docs/`](docs/). All times
are UTC.

| Component | State |
|---|---|
| Recorder, continuity checker, ETL to Parquet, DuckDB queries | done |
| Second, always-on recorder PC; two independent captures of the same streams compared message by message | done |
| Python reference L2 book, validated against REST snapshots | done |
| Clock offset to the exchange, corrected latency | done |
| Data quality per UTC day (time and book coverage, holes, gaps, snapshot checks); every report reproducible on a window of hours | done |
| C++17 L2 book and replay engine (pybind11): sorted vector, `std::map` and a price ladder designed from a profile of the update stream; differential tests against the Python reference; benchmark | done |
| Features, step 1: the k best levels of each side after every event from the C++ engine, with the exchange time `E` of each event; checked against the Python reference | done |
| Features, step 2: one row per applied event (best quotes, mid, spread, weighted mid, depth imbalance, order flow imbalance at levels 1 to 10, trades since the previous event), one Parquet file per UTC day; checked against a naive per-event reference | done |
| Order flow imbalance against 10-second price changes (Cont, Kukanov and Stoikov), per day, in and out of sample | done |
| Microstructure research (spread, depth imbalance, order flow imbalance, microprice, short-horizon prediction) | in progress |
| Simulator (Avellaneda–Stoikov quoting, signal-based taking, fees, latency and queue models, P&L attribution) | planned |

## Data sources

Two PCs have recorded the same streams, each over its own connection, into raw hour files named alike:

| Recorder | Raw hour files | Raw logs | Parquet |
|---|---|---|---|
| Laptop, also the development PC (`huawei` in the reports) | `2026-11-24T23` to `2026-11-28T00` (stopped at 00:01) | `data/raw/` | `data/parquet/` |
| Always-on PC (`msi`) | from `2026-11-27T22` (started at 22:40:29), still recording | `data/raw_msi/` (copies) | `data/parquet_msi/` |

The always-on PC's raw hours are the master data. They are gzipped there by `compress_raw.py`,
uploaded with a SHA-256 manifest to a cloud folder that keeps them as an off-site backup, downloaded to
the development PC, checked against the manifest, and converted there by the same `etl.py`
(`python etl.py --raw data\raw_msi --out data\parquet_msi --include-latest`). The Parquet files thus
always come from the tested code on the research machine. The hours are transferred in batches; the
first batch is `2026-11-27T22` to `2026-11-28T23`.

## Architecture

```
Binance spot, BTCUSDT
  WebSocket: depth@100ms diffs + trades (one combined stream)
  REST: /api/v3/depth?limit=5000 at connect and every 10 min (a failed request is retried after
        5 s, doubling up to 60 s), /api/v3/time every 60 s
        |
   recorder.py                         appends what it receives, never builds a book
        |
   data/raw/BTCUSDT/<UTC hour>.log     "<rx_ns> <session> <kind> <payload>"
        |                    |
 check_continuity.py      etl.py       finished hours only, atomic writes
 (gaps, holes, errors)       |
 compare_captures.py         |
 (two PCs, same streams)     |
   data/parquet/BTCUSDT/<table>/<UTC hour>.parquet
        |                    |                       |
   explore.py         replay.py + book.py        clock.py
   (DuckDB queries)   (L2 book, validation)      (clock offset, latency)
                             |
                      lobcpp: C++ book + replay (cpp/), same results (crosscheck.py)
                             |
                      features.py: features per applied event, one Parquet file per UTC day
```

Design rules:

- **Record raw, derive later.** The recorder stores the exchange JSON unchanged with a local
  receive timestamp. A bug found later in the ETL, the book or an analysis is fixed by replaying the logs.
- **Check every result against an independent source:** update ids for continuity, REST snapshots
  for the book, Binance server time for the clock.
- **Idempotent ETL:** one Parquet file per table per UTC hour, written to a temporary file and then
  renamed; hours already converted are skipped unless `--force`.

## Quick start (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

python recorder.py                                   # terminal 1: records and reconnects by itself
python etl.py                                        # terminal 2: converts every finished UTC hour
python etl.py --raw data\raw_msi --out data\parquet_msi --include-latest   # hours copied from another PC
python check_continuity.py data\raw\BTCUSDT\*.log*   # sequence gaps, holes between sessions, errors
python compare_captures.py --b data\raw_msi          # the same hours recorded by another PC
python compress_raw.py                               # gzip finished raw hours (lossless, verified)
python replay.py                                     # rebuilds the book, validates the top 100 levels
python clock.py                                      # clock offset and corrected latency
python explore.py                                    # DuckDB sanity, latency spike and clock step queries
python days.py                                       # data quality per UTC day (coverage, book, snapshot checks)
# replay, crosscheck, bench, clock, explore and days take --from / --to (UTC hours, e.g. 2026-11-24T23)
python -m pytest -q                                  # tests

# C++ engine: Visual Studio 2022 with "Desktop development with C++", venv active
$py = (Get-Command python).Source -replace '\\', '/'
$pb = (python -c "import pybind11; print(pybind11.get_cmake_dir())") -replace '\\', '/'
cmake -S cpp -B build -G "Visual Studio 17 2022" -A x64 -DPython_EXECUTABLE="$py" -Dpybind11_DIR="$pb"
cmake --build build --config Release
.\build\Release\lob_tests.exe                        # C++ unit tests
python replay.py --engine cpp-ladder                 # same report as replay.py, C++ engine (price ladder)
python crosscheck.py                                 # Python and C++ engines must agree exactly
python crosscheck.py --depth 10                      # also the 10 best levels per side after every event
python features.py                                   # features per applied event, one Parquet file per UTC day
python check_trades.py                               # every trade inside a run of its session, or why not
python ofi_regression.py                             # order flow imbalance against 10 s price changes, per day
python bench.py                                      # speed (data already in memory) and update profile
```

## Data format

### Raw logs: `data/raw/<SYMBOL>/<YYYY-MM-DDTHH>.log` (git-ignored)

One record per line: `<rx_ns> <session> <kind> <payload>`. Finished hours can be gzip-compressed to
`<YYYY-MM-DDTHH>.log.gz` by `compress_raw.py` (lossless: the decompressed bytes are checked against
the original with SHA-256 before the `.log` is deleted); `etl.py`, `check_continuity.py` and
`compare_captures.py` read both.

| Field | Meaning |
|---|---|
| `rx_ns` | local wall-clock receive time, ns since epoch (PC clock, not corrected) |
| `session` | id of the WebSocket connection: unix seconds at connect |
| `kind` | `open`, `ws` (stream message), `snap` (REST snapshot), `clk` (clock sample), `err`, `close` |
| `payload` | exchange JSON, unchanged; `clk`: `{"t0", "t1", "srv"}` with local ns before and after `GET /api/v3/time` |

### Parquet tables: `data/parquet/<SYMBOL>/<table>/<YYYY-MM-DDTHH>.parquet` (git-ignored)

| Table | One row per | Columns |
|---|---|---|
| `depth_events` | depth message | `rx_ns, session, event_ms (E), first_id (U), last_id (u), n_bids, n_asks` |
| `depth_updates` | price level in a depth message | `rx_ns, session, event_ms, last_id, side (0 bid, 1 ask), price, qty` (qty 0 removes the level) |
| `trades` | trade | `rx_ns, session, event_ms, trade_id, price, qty, trade_ms, buyer_is_maker` |
| `snapshots` | level of a REST snapshot | `rx_ns, session, last_update_id, side, price, qty` |
| `clock` | clock sample | `rx_ns, session, offset_ms, rtt_ms, server_ms` |
| `session_log` | `open` / `err` / `close` record | `rx_ns, session, kind, text` |

Prices and quantities are float64 parsed from the exchange's decimal strings; the same string always
gives the same float, so exact comparisons are valid. The C++ engine uses integer ticks and lots.

## L2 book reconstruction (`book.py`, `replay.py`)

A depth diff gives the new total quantity of each changed price level; quantity 0 removes the level.
The data are aggregated per price level (L2): individual orders, queue positions and price-time
priority cannot be reconstructed from them.

Per session (one WebSocket connection; every session starts without a book), following Binance's
"How to manage a local order book correctly":

1. **Sync.** Snapshots are placed by their update id `L`, not by their receive time (offline, all
   snapshots are known in advance). The first event with `u > L` must satisfy `U <= L + 1`; the book
   becomes the snapshot and that event is applied. A snapshot with `L + 1 < U` is older than the
   stream data and unusable.
2. **Apply.** An event with `u <= last_u` is stale and ignored. `U > last_u + 1` is a gap: the book is
   dropped until the next usable snapshot (resync).
3. **Validate.** Every later snapshot is compared with the book in the state of the same update id,
   over the snapshot's top N levels per side; a missing level and an extra level both count. If `L`
   falls strictly inside a 100 ms event, the levels that event touches are ambiguous and excluded.
4. **Classify mismatches.** *Untracked*: the level is missing from the book and lies beyond the sync
   snapshot's depth (below its lowest bid or above its highest ask), where a 5000-level snapshot
   shows nothing until a diff touches the level. *Unexplained*: any other mismatch, which would be a
   bug or bad data and must be 0.

## C++ engine (`cpp/`, Python module `lobcpp`)

- `book.hpp`: the same L2 book semantics as `book.py`, with prices as integer ticks (0.01 USDT) and
  quantities as integer lots (1e-8 BTC). Each side is one of three interchangeable containers with the
  same interface: a sorted `std::vector`, a `std::map`, or a price ladder (below, the default).
- `replay.hpp`: the state machine of `replay.py` (sync, gaps, stale events, snapshot checks,
  untracked / unexplained mismatches), generic over the book container, processing one hour per call
  and giving the top of book after every event. With `depth=k` it also gives the k best levels of
  each side (price and quantity) after every event, as n × k arrays: 0 where a side has fewer than k
  levels and while the book is not synced, the same rule as for the top of book. The features of
  the research are computed from these arrays in Python, so a new feature needs no C++ change.
- `bindings.cpp`: the pybind11 module. Events and levels travel as NumPy arrays in CSR layout
  (event *i* owns levels `offsets[i]` to `offsets[i+1]`), so an hour goes to C++ in one call without
  copying.
- `bookdata.py`: Parquet → integer arrays. A price that is not a whole number of ticks raises an error
  instead of being rounded. The conversion is exact both ways: `ticks / 100` is the same double as the
  exchange's decimal string, so the two engines' results can be compared with `==`. Each event also
  carries its exchange time `E` (ms), the clock of the research; the receive time is kept for latency.

### Price ladder (`LadderSide` in `book.hpp`)

Designed from a profile of the real update stream (`bench.py` sections 4–6 in
[`benchmark.txt`](docs/benchmark.txt)), not assumed:

- 70.5 % of the applied level updates insert or erase a price level, with on average 275 better levels
  above it: expensive for a sorted vector (see "Why the vector loses" below).
- Counted in ticks from the best price of the same side, just before each update: 63.78 % of the
  updates land within 20.47 USDT of it, 89.05 % within 163.83 USDT, 94.66 % within 655.35 USDT. 0.77 %
  set a new best price, all within 163.83 USDT of the old one. A far cluster of 2.95 % lands 5,243 to
  20,972 USDT behind the best price.
- When an update erases the best level, the next level is 1 tick away in 27.17 % of the cases and
  within 255 ticks in 99.29 %.

The design that follows from this:

- **Array window.** Each side has an array of W = 2^N quantities, one slot per tick, over a window of
  prices around the best price: slot *i* holds the level whose key is `base + i` (quantity 0: no
  level). An update inside the window is one array access: no search, no allocation, no shifting.
- **Keys.** Bid key = price, ask key = −price: on both sides a larger key is a better price, so one
  implementation serves both.
- **Deep levels.** Levels below the window, the far cluster among them, live in a `std::map`.
- **Best level.** The highest occupied slot. When it is erased, the array is scanned downwards: the
  next level is close, so a bitmap of the occupied slots is not needed.
- **Window moves.** When an insert lands above the window, or erases leave the best level below the
  middle of the window, the window moves so that the best level lands on slot 3W/4 − 1. A move costs
  O(W) and is rare: the best price has to move by about W/4 first.
- **Invariants**, checked by `valid()` after the updates in the tests: levels at or above `base` are in
  the array, deeper ones in the map, none above the window; the level count and the highest occupied
  slot are exact; a side that is not empty has its best level in the upper half of the window. So the
  window always covers at least W/2 ticks behind the best price.

**Window size.** The last invariant turns the distance profile into an upper bound on the share of the
updates that can reach the `std::map`: those more than W/2 ticks behind the best price. The measured
share stays under it for every window (`bench.py` section 1):

| Window | Width | Array per side | Updates via the `std::map`: bound / measured | Window moves in 24 h |
|---|---|---|---|---|
| 2^12 ticks | 40.96 USDT | 32 KiB | ≤ 35.5 % / 28.32 % | 36,281 |
| 2^14 ticks | 163.84 USDT | 128 KiB | ≤ 15.7 % / 12.68 % | 4,517 |
| 2^16 ticks | 655.36 USDT | 512 KiB | ≤ 5.8 % / 4.83 % | 361 |
| **2^18 ticks (default)** | 2,621.44 USDT | 2 MiB | ≤ 3.5 % / 3.37 % | 19 |

2^16 is already past the knee of the distribution and was the first choice. The per-event timings
(below) changed it to 2^18. After a sync the window reaches 3W/4 behind the best price: 491.5 USDT for
2^16 but 1,966 USDT for 2^18, while the sync snapshots spanned 2,910–3,410 USDT from the deepest bid to
the deepest ask. With 2^16 every deeper level of the snapshot is a `std::map` insert, and the session
sync is the costliest kind of event: median 377.2 µs, against 185.3 µs with 2^18. 2^18 also moves the
window 19 times in 24 h instead of 361. The price is memory: 2 MiB per side instead of 512 KiB. Of its
remaining 3.37 % of updates via the map, 2.95 points are the far cluster, which no reasonable window
covers.

**Testing.**

- `lob_tests` (C++) runs every container against a deliberately naive book (unsorted vector, linear
  search) on 200,000 random updates per seed, the ladder also with windows of 4 and 8 slots, where the
  window moves at almost every update and the map is used all the time. A random walk with price jumps
  of up to 3/4 of a window moves the ladder's window thousands of times in both directions, with the
  invariants checked after every update (every 64th update for windows above 1024 slots), plus
  hand-computed edge cases on 8 slots.
- pytest compares the C++ books and replay engines, an 8-slot ladder among them, with the Python
  reference after every event, on random multi-session streams and through Parquet.
- The k best levels per event (`depth=k`) are compared with the Python book (`L2Book.top`) after every
  event, for several k between 1 and 64, on the same scenarios and random streams (gaps, stale events,
  unsynced periods, rows shorter than k, the 8-slot ladder walking from its array into its map) and
  through Parquet; k = 1 must equal the top of book, and `depth=0` must return exactly the earlier
  outputs. NumPy hands C++ uninitialized arrays, so a level left unwritten could pass a Python test by
  luck: a C++ test (`lob_tests`) fills the output buffers with -7 first.
- Mutation testing by hand, in a Linux build: bugs deliberately injected into the ladder (off-by-ones
  in the window bounds and in the moves, missing count updates, a wrong scan bound, ask keys not
  negated, an empty side not re-anchored) were all caught by `lob_tests`. AddressSanitizer and
  UndefinedBehaviorSanitizer runs of `lob_tests` and of pytest were clean. For the level output, 19
  injected bugs (a wrong row stride, bids taken from the asks, one level too many or too few, no zero
  padding, levels written while not synced, a wrong `E` column, a hook called before the event) were
  all caught, and the sanitizer runs were clean again.
- On real data: the same results as the Python reference with both windows (next section).

## Order-book features (`features.py`)

One row per applied depth event (the book is synced and the event is not stale), computed in NumPy
from the C++ engine's 10 best levels per side after every event and from the trades, and written as
one Parquet file per UTC day of the exchange time `E`: `data/features/<SYMBOL>/<YYYY-MM-DD>.parquet`
(`data/features_msi/` for the always-on PC). Prices in USDT, quantities in BTC.

| Columns | Meaning |
|---|---|
| `event_ms`, `rx_ns`, `session`, `last_id` | exchange time `E` (the research clock), receive time (for latency models only), session, last update id `u` |
| `run_start` | first row of a run: a stretch of one session with a synced book and no sequence gap |
| `bid_px`, `bid_qty`, `ask_px`, `ask_qty`, `mid`, `spread_ticks` | best quotes, mid price, spread in ticks of 0.01 USDT |
| `wmid` | weighted mid (P<sub>a</sub>·Q<sub>b</sub> + P<sub>b</sub>·Q<sub>a</sub>) / (Q<sub>b</sub> + Q<sub>a</sub>) |
| `imb_1`, `imb_5`, `imb_10` | depth imbalance (ΣQ<sub>b</sub> − ΣQ<sub>a</sub>) / (ΣQ<sub>b</sub> + ΣQ<sub>a</sub>) over the 1, 5 and 10 best levels |
| `ofi_1` … `ofi_10` | order flow imbalance at level m between the previous row of the run and this one |
| `trade_count`, `buy_qty`, `sell_qty` | trades of the session with trade time in (E(n−1), E(n)], split by the side that took liquidity |

Order flow imbalance at level m, with p and q the price and quantity of the m-th best bid (b) or ask (a)
(Cont, Kukanov and Stoikov 2014 for m = 1; per level as in the multi-level OFI of Xu, Gould and
Howison): e<sub>m</sub>(n) = q<sub>b</sub>(n)·1{p<sub>b</sub>(n) ≥ p<sub>b</sub>(n−1)} −
q<sub>b</sub>(n−1)·1{p<sub>b</sub>(n) ≤ p<sub>b</sub>(n−1)} − q<sub>a</sub>(n)·1{p<sub>a</sub>(n) ≤
p<sub>a</sub>(n−1)} + q<sub>a</sub>(n−1)·1{p<sub>a</sub>(n) ≥ p<sub>a</sub>(n−1)}. Positive means buying
pressure: bids added or raised, asks removed or lifted.

Design choices:

- **The engine outputs the book, Python computes the features.** The k best levels are a stable
  interface, verified once against the Python reference; features change often during research and
  are a few vectorized lines each, with their own tests.
- **Runs, not only sessions.** A feature that compares a row with the previous one (OFI, trades since
  the previous event) must not compare across a jump of the book. A run ends at a new session, at an
  unsynced event, and at a sequence gap, also when the next snapshot resyncs the book on the gap event
  itself: that event is then applied like any other, so its status does not show the resync. The rule
  of the replay does: event n continues the run of the previous applied event p only if
  U(n) ≤ u(p) + 1. Stale events make no row and do not end a run.
- **Missing, not zero:** those features are missing at the first row of a run, and OFI at level m also
  where the m-th level is missing. Missing values are NaN in memory and null in Parquet: DuckDB's `avg`
  and `count` skip a null but not a NaN.
- **Exact arithmetic inside:** the comparisons and sums run on integer ticks and lots; values become
  USDT and BTC at the end.
- **Trades by exchange time, within the session.** A trade with time T in (E(n−1), E(n)] belongs to
  event n, one exactly at E(n) included: depth events and trades have separate sequences, so their
  order is known only to the millisecond. E is taken as its running maximum within the run, so the
  intervals never overlap even if E went back, and no trade counts twice. The hour files are cut by
  receive time, so the trades of an interval next to an hour's edge are read from the neighbouring
  hour files too.
- **Hour by hour.** The replay runs once over the whole window, one hour per call; the last row of
  the open run is carried to the next hour. A day is written once the first hour of the next day has
  been processed (the receive and the exchange clocks differ by seconds). A day that the chosen window
  cuts (one of its hours, 23:00 the day before or 00:00 the day after exists but lies outside
  `--from/--to`) is not written, so a narrow test window never overwrites a complete day.
- **The weighted mid is not the micro-price.** Stoikov's micro-price (2018) is the expected future mid
  given the imbalance and the spread, estimated from data; the weighted mid is a first approximation.

Limits: the depth stream comes in 100 ms batches, so OFI is measured per batch, and orders that appear
and vanish inside a batch are invisible. L2 data: no queue positions.

Verification (`tests/test_features.py`, Linux): by hand, OFI with the price moving up, staying and
moving down on each side, imbalance, spread and weighted mid, the runs (sync, resync after a gap,
resync on the gap event, an old event after a gap, a new session whose ids continue the old one's,
stale events), every split of a stream into chunks, and the trade interval bounds; every column
against a naive per-event reference written from the definitions (Python book of `replay.py`, whose
book object is replaced at every sync, so `book is previous_book` finds the runs without the U/u rule;
Python integers and fractions; a linear scan over the trades) on random multi-session streams through
four C++ engines and 1 to 3 chunks; end to end from raw logs with depth and trade lines across
midnight to one Parquet file per day, nulls and types included. Of 49 bugs injected into `features.py`,
48 were caught; the other one changes no output (an equivalent mutant).

### First run: the laptop's days ([`features_huawei.txt`](docs/features_huawei.txt))

`python features.py` on all the laptop's converted hours (`2026-11-24T23` to `2026-11-27T23`, 73 files):
24.4 s. Days are days of the exchange time `E`.

| Day (UTC) | Rows | Runs | Spread 1 tick | 2 ticks | 3 ticks or more | Widest spread |
|---|---|---|---|---|---|---|
| 2026-11-24 (from 23:02) | 27,415 | 2 | 99.95 % | 0.00 % | 0.04 % | 6.02 USDT |
| 2026-11-25 | 861,515 | 5 | 99.78 % | 0.02 % | 0.20 % | 46.34 USDT |
| 2026-11-26 | 856,807 | 7 | 99.93 % | 0.01 % | 0.06 % | 17.18 USDT |
| 2026-11-27 | 813,611 | 27 | 99.87 % | 0.01 % | 0.12 % | 24.00 USDT |

- A row is a 100 ms batch with a synced book. The runs equal the syncs that `days.py` counts on each
  day (2, 5, 7, 27): no sequence gap, so every run starts with a new session. Values are missing only
  at the first row of a run: no empty side, no missing level among the 10 best and no crossed book
  (spread ≤ 0) on any day.
- **The spread was one tick (0.01 USDT) at 99.78 % to 99.95 % of the rows:** the minimum spread is
  binding almost all the time. Spreads of three ticks or more were more frequent than spreads of two
  ticks (0.20 % against 0.02 % of the rows on 2026-11-25), and the widest reached 46.34 USDT. When they
  happen and why is not examined yet.
- One more file holds 15 rows dated 2026-11-28: events of the first 1.5 s after midnight (exchange
  time) that the laptop received before midnight by its own clock, which was about 1.56 s behind the
  exchange's that night (the capture comparison below: offset +1,557.2 ms). They sit in the hour file
  `2026-11-27T23`; the laptop's last hour file, `2026-11-28T00`, is not converted. This is why a
  window that leaves out 23:00 of the day before counts as cutting a day.
- **Every trade is accounted for** ([`trades_check_huawei.txt`](docs/trades_check_huawei.txt)).
  `check_trades.py` counts again, with DuckDB from the trade table, where each trade lies against the
  runs of its session in the feature files. Of the 14,398,942 trades of these hours, 14,296,014 lie
  inside a run, exactly the sum of `trade_count` in the feature files. The others: 92,378 in the one
  session that never synced (2026-11-27 14:31:11, 379.9 s long, 243 trades per second against 56 over
  the whole day), 9,921 before the first row of their session (9,911 of them on 2026-11-27, where
  syncs took up to 20.9 s that afternoon) and 629 after the last row of their session.
- That session's snapshot request timed out at 14:31:27, 16 s after its first depth event
  ([`explore_2026-11-27T14.txt`](docs/explore_2026-11-27T14.txt), logged errors), and the recorder of
  that day did not retry it: the next snapshot was due 10 minutes later, and the keepalive closed the
  connection at 14:37:41. The laptop's connection was poor during that whole hour: 11 opening
  handshakes timed out, 10 connections were closed by the keepalive, 3 DNS lookups failed, and 52 of
  its 59 minutes had a latency spike above 500 ms. Since commit a1d3955, made that evening, a failed
  snapshot request is retried after 5 s.

## Order flow imbalance and price changes (`ofi_regression.py`)

The first research question, after Cont, Kukanov and Stoikov (2014) on 50 US stocks: does the order
flow at the best quotes explain the price change over the same short interval? The exchange time `E`
is cut into 10 s intervals. For each interval, dP is the change of the mid price in ticks from the row
just before the interval to its last row, and OFI(m) the sum of the rows' `ofi_m`, which covers exactly
the same book changes. Intervals with a run start are left out (their first row has no previous row in
the same run). Per day, least squares with an intercept: dP = a + b·OFI(1), with a standard error robust
to heteroskedasticity, and dP on OFI(1) … OFI(10) together (the multi-level OFI of Xu, Gould and
Howison). R² in sample, and out of sample with the coefficients of the previous day.

The laptop's days ([`ofi_regression_huawei.txt`](docs/ofi_regression_huawei.txt)):

| Day (UTC) | Intervals | Depth at the best quotes | b, ticks per BTC (s.e.) | R², level 1 | with the previous day's b | R², 10 levels | with the previous day's coefficients |
|---|---|---|---|---|---|---|---|
| 2026-11-24 (from 23:02) | 277 | 2.97 BTC | 33.9 (1.8) | 0.659 | – | 0.708 | – |
| 2026-11-25 | 8,626 | 2.52 BTC | 44.9 (0.6) | 0.551 | 0.516 | 0.578 | 0.507 |
| 2026-11-26 | 8,620 | 2.93 BTC | 37.9 (0.6) | 0.530 | 0.500 | 0.557 | 0.472 |
| 2026-11-27 | 8,175 | 2.77 BTC | 42.8 (0.9) | 0.452 | 0.442 | 0.478 | 0.463 |
| All four, one fit | 25,698 | | 42.3 (0.4) | 0.512 | | 0.533 | |

- **The order flow at the best quotes explains about half of the variance of the 10-second mid-price
  changes:** R² 0.45 to 0.55 on the full days, with a slope of 38 to 45 ticks (0.38 to 0.45 USDT) per
  BTC of net buying flow. Cont et al.'s regressions on 50 NYSE stocks reach a mean R² of about 65 %
  (as Xu, Gould and Howison summarize them).
- **The relation carries over to the next day:** with the previous day's coefficients the R² is lower
  by 0.01 to 0.04 only.
- **The deeper levels do not help out of sample here.** Ten levels add 0.02 to 0.03 of R² in sample, but
  with the previous day's coefficients they beat level 1 only on 2026-11-27 (0.463 against 0.442) and
  do worse on 2026-11-25 and 2026-11-26. In the fit over all four days the coefficients of levels 2 to
  10 change sign from level to level (−10.6 at level 2, +40.4 at level 9 ticks per BTC): the mark of
  strongly correlated regressors rather than of a stable effect. On six Nasdaq stocks, Xu, Gould and
  Howison found the out-of-sample fit improving with each added level; on these three days it does not.
- **Depth:** on the three full days the slope was smaller when the depth at the best quotes was larger
  (2.52 BTC: 44.9; 2.77 BTC: 42.8; 2.93 BTC: 37.9 ticks per BTC), the direction of the inverse
  proportionality that Cont et al. found. Three days cannot measure that relation.
- This is a contemporaneous relation: it explains a price change by the order flow of the same
  interval, which is not known before the interval ends. It predicts nothing by itself; prediction from
  the past flow comes later (labels and walk-forward validation).

Verification (`tests/test_ofi_regression.py`, Linux): the intervals against a plain loop (run starts,
stalls that leave intervals empty, E going back across an interval's start, a missing level, an empty
side, a day file that starts inside a run); a noise-free linear relation recovered exactly although the
mid jumps at every run start; least squares, HC1 standard errors and R² against closed forms; the
command line on synthetic day files. All 16 bugs injected into `ofi_regression.py` were caught.

## Clock and latency (`clock.py`)

`rx_ns` comes from the PC clock and `E` from Binance's, so `rx − E` mixes network latency with the
clock error. Each clock sample brackets `GET /api/v3/time` between local times `t0` and `t1`:

- offset estimate (Binance − PC, Cristian's algorithm): `serverTime − (t0 + t1) / 2`, exact only if
  the request and the response take equal time;
- without that assumption: `serverTime − t1 <= offset <= serverTime + 1 − t0` (width = RTT + 1 ms).

Only samples with `RTT <= min RTT + 20 ms` are used. The offset is interpolated linearly between
them; messages more than 10 min from a good sample are not corrected. Corrected latency =
`rx + offset − E`. Its absolute level carries an uncertainty of about ±RTT/2 (path asymmetry cannot be
observed); its changes over time are measured much more precisely.

## Data-quality report

Window: 24 UTC hour files, first depth message 2026-11-24 23:02:12, last 2026-11-25 22:59:59 (23.96 h).

### Volume ([`explore_report.txt`](docs/explore_report.txt))

| Table | Rows |
|---|---|
| depth_events | 853,159 (about 36,000 per full hour: one per 100 ms) |
| depth_updates | 44,064,700 |
| trades | 5,310,816 |
| snapshots | 1,460,000 (146 snapshots × 5000 levels per side) |
| clock | 73 (clock sampling started at 21:46 on 2026-11-25) |
| session_log | 21 |

### Continuity, sessions and holes ([`continuity_report.txt`](docs/continuity_report.txt))

- **0 sequence gaps** in all 7 sessions with data. The Python checker, the SQL `lag()` cross-check
  in `explore.py` and `replay.py` agree.
- 10 sessions, 7 with data (3 connection attempts failed on DNS).
- 6 holes between sessions, 827.0 s in total: **coverage 99.04 %** of the 23.96 h span.
  Two holes are manual restarts (692.2 s, and 53.6 s to deploy clock sampling); the 4 automatic
  reconnects account for 81.2 s.

| Session | Start → end (UTC) | Hours | Depth events | How it ended | Hole before next |
|---|---|---|---|---|---|
| 1795561331 | 11-24 23:02 → 23:07 | 0.08 | 2,957 | manual restart | 692.2 s |
| 1795562322 | 11-24 23:18 → 11-25 01:05 | 1.79 | 63,901 | keepalive ping timeout (close code 1011) | 12.1 s |
| 1795568757 | 01:05 → 07:06 | 6.00 | 215,529 | connection lost without a close frame, then 3 DNS failures | 47.7 s |
| 1795590376 | 07:06 → 14:10 | 7.07 | 254,173 | connection lost without a close frame | 10.1 s |
| 1795615814 | 14:10 → 17:15 | 3.08 | 110,848 | connection lost without a close frame | 11.3 s |
| 1795626911 | 17:15 → 21:45 | 4.51 | 162,123 | manual restart (clock sampling deployed) | 53.6 s |
| 1795643189 | 21:46 → 22:59 | 1.22 | 43,628 | still recording at the end of the window | – |

### Order book validation ([`replay_top100.txt`](docs/replay_top100.txt), [`replay_top1000.txt`](docs/replay_top1000.txt), [`replay_top5000.txt`](docs/replay_top5000.txt), `validation_top*.csv`)

- Every session synced 0.2–0.7 s after its first depth message; 19 events in total arrived before
  sync. 0 stale events, 7 syncs (one per session), no resync needed.
- 139 snapshot checks (146 snapshots minus the 7 used for sync); the book was never crossed at a check.

| Levels per side | Levels compared | Mismatches | Untracked | Unexplained |
|---|---|---|---|---|
| 100 | 27,800 | **0** | 0 | 0 |
| 1000 | 278,000 | 344 (3 checks: 13:46, 13:56, 14:06) | 344 | **0** |
| 5000 | 1,390,000 | 159,037 (138 of 139 checks) | 159,037 | **0** |

- The sync snapshots spanned 2,910–3,410 USD from deepest bid to deepest ask. The top-1000
  mismatches all come from the end of the 7.07 h session, when the price had moved toward the edge
  of the range known since sync.
- In all 139 checks the snapshot's `lastUpdateId` was equal to the last update id `u` of a diff event:
  in this data no snapshot fell inside a 100 ms event, so the ambiguity exclusion (implemented and
  tested) was never used.
- Speed: see "C++ engine: agreement and speed" below.

### Clock ([`clock_report.txt`](docs/clock_report.txt), [`clock_report_slack40.txt`](docs/clock_report_slack40.txt), [`explore_report.txt`](docs/explore_report.txt))

- 73 clock samples over 1.21 h; RTT min / p50 / p99 = 223 / 249 / 5544 ms; 12 good samples
  (RTT <= 243 ms).
- Offset (Binance − PC) median 216.6 ms: the PC clock was behind. Bounds width about 243 ms.
- **Clock steps**, confirmed by the Windows event log ([`windows_time_events.txt`](docs/windows_time_events.txt):
  System log, Kernel-General event 1; both changes were made by `svchost.exe`, the process that hosts
  the Windows Time service):

  | Time (UTC) | Step in the event log | Estimate from the market data alone |
  |---|---|---|
  | 2026-11-24 23:12:18 | +1,936 ms | +1,933 ms: session medians of `rx − E` −1813 → +36 ms across the first manual restart, plus 1.13 h of drift at ≈ 75 ms/h |
  | 2026-11-25 19:29:25 | +1,539 ms | +1,536 ms: per-minute median of `rx − E` −1424 → +112 ms, and it stays there |

- **Drift: three estimates agree.** +73.8 ms/h from a linear fit on the good clock samples (+69.9 ms/h
  with a 40 ms RTT slack); ≈ 75 ms/h from the session medians of `rx − E` between the steps (session
  mid-times); 75.9 ms/h from the event log (1,539 ms accumulated in the 20.29 h between the two syncs,
  assuming the first one set the clock exactly). About 20 ppm.
- **Offset cross-check.** 75.9 ms/h over the 3.0 h from the 19:29 sync to 22:30 predicts an offset of
  228 ms; the clock samples give 223–224 ms (median offset over 22:00–23:00). The agreement within about
  5 ms suggests that the path asymmetry to Binance is small, but it rests on the accuracy of Windows'
  own time sync, which is not measured here.
- The same log has no sleep/resume or boot event during the window: the last time Windows restored the
  clock from the hardware clock was 2026-11-24 22:43:54, before recording started.
- Consequence: uncorrected `rx − E` is not comparable across hours. Sessions before 21:46 on
  2026-11-25 have no clock samples. The event-log steps and the 75.9 ms/h drift would allow a
  piecewise-linear correction of them; it is not done here because it would rest entirely on the
  accuracy of Windows' own time sync.

### Latency ([`clock_report.txt`](docs/clock_report.txt), [`explore_report.txt`](docs/explore_report.txt))

Corrected one-way latency, last session (21:46–22:59, 100 % covered by clock samples):

| Messages | Corrected p50 | Corrected p99 | p50 bounds without the symmetry assumption |
|---|---|---|---|
| depth events (`rx − E`) | 120 ms | 2,224 ms | [1, 242] ms |
| trades (`rx − T`, trade time) | 124 ms | 601 ms | [5, 245] ms |

- With a 40 ms RTT slack the p50 values are 122 / 126 ms. The p50 is close to RTT/2, as expected
  under the symmetric-path assumption.
- Hourly check: from 21:00 to 22:00 the raw `rx − E` p50 moved from −58 to −99 ms with the clock
  drift; the corrected p50 moved from 124 to 120 ms.
- **Spikes:** in 110 of 1,428 minutes (7.7 %) the max − median of `rx − E` within the minute exceeded
  500 ms (this measure needs no clock correction). Not significantly more frequent in minutes with a
  REST snapshot: 15 of 146 (10.3 %) vs 95 of 1,282 (7.4 %), Fisher's exact test p ≈ 0.25.
- **Stalls:** before the keepalive timeout at 01:05 the minute median of `rx − E` rose by 4.4 s; at
  22:32–22:33 messages arrived up to 20.6 s after the minute median, without a disconnect, and a clock
  request in the same minute took 13.9 s, so the stall was not specific to the WebSocket. Messages were
  delayed, not lost (0 sequence gaps).
- Consequence for research: use the exchange time `E` as the event clock and `rx` only to model latency.

## Data quality per day ([`days_huawei.txt`](docs/days_huawei.txt), [`days_msi.txt`](docs/days_msi.txt))

A walk-forward evaluation by day needs complete days. `days.py` replays the laptop's whole recording
(the hour files `2026-11-24T23` to `2026-11-27T23`) once and cuts the results at midnight UTC:

| Day (UTC) | Hours | Time coverage | Book coverage | Holes, longest | Sequence gaps | Snapshot checks (top 1000) | Mismatched levels | Unexplained |
|---|---|---|---|---|---|---|---|---|
| 2026-11-24 (from 23:02) | 1 | 3.21 % | 3.21 % | 1, 692.2 s | 0 | 4 | 0 | 0 |
| 2026-11-25 | 24 | 99.84 % | 99.84 % | 5, 53.6 s | 0 | 141 | 344 | 0 |
| 2026-11-26 | 24 | 99.82 % | 99.82 % | 7, 65.2 s | 0 | 139 | 0 | 0 |
| 2026-11-27 | 24 | 95.21 % | 94.68 % | 28, 2,376.6 s | 0 | 126 | 1,171 | 0 |

- Time coverage: the share of the 86,400 s of the day between the first and the last depth event of a
  session (receive time). Book coverage: the share with a synced book, from a sync to a sequence gap
  or to the end of the session, as decided by the state machine of `replay.py`.
- No sequence gap and no unexplained mismatch on any day. Every mismatched level is *untracked*
  (beyond the depth of the sync snapshot); the 344 of 2026-11-25 are those of the 24 h validation.
- 2026-11-25 and 2026-11-26 are complete days. 2026-11-27 lost 4,139.1 s in 28 holes, the longest
  2,376.6 s. Its book coverage is 0.53 points below its time coverage: 29 sessions had data that day
  (one began on 2026-11-26) and only 27 synced, with no sequence gap, so one session never synced.
  Since commit a1d3955 the recorder retries a failed snapshot request after 5 s instead of waiting
  10 minutes for the next one.
- Clock after the 24 h window ([`windows_time_events_2026-11-25_28.txt`](docs/windows_time_events_2026-11-25_28.txt)):
  the laptop's clock was stepped by +2,205 ms on 2026-11-27 at 01:40:29, and a change of 0 ms was
  logged on 2026-11-26 at 01:40:27. The research uses the exchange time `E`, so this matters only for
  latency on those days.
- Which days the research will use is decided with it; no threshold is applied here.

### The always-on PC

`python days.py --parquet data\parquet_msi --top 1000` on the first batch (hours `2026-11-27T22` to
`2026-11-28T23`):

| Day (UTC) | Hours | Time coverage | Book coverage | Holes, longest | Sequence gaps | Snapshot checks (top 1000) | Mismatched levels | Unexplained |
|---|---|---|---|---|---|---|---|---|
| 2026-11-27 (from 22:40) | 2 | 5.52 % | 5.52 % | 0 | 0 | 7 | 0 | 0 |
| 2026-11-28 | 24 | 100.00 % | 100.00 % | 0 | 0 | 144 | 0 | 0 |

- 2026-11-28 is the first day of the recording without a hole: one connection the whole day, 855,527
  depth events and 2,430,799 trades, no sequence gap, and not one mismatched level in 144 snapshot
  checks over the top 1000 levels per side. The two hours of 2026-11-27 are the ones compared with the
  laptop's capture (next section): the same 47,196 depth events and 88,519 trades.
- All the always-on PC's hours so far, checked on that PC
  ([`continuity_msi_2026-11-30.txt`](docs/continuity_msi_2026-11-30.txt), 2026-11-27 22:40:29 to
  2026-11-30 00:15:20, 49.58 h): 4 connections with data, no sequence gap, and 3 holes of 35.7, 13.7
  and 30.5 s (79.9 s, coverage 99.96 %).
- The first connection lasted 45.68 h. Binance's documentation says that a connection to
  `stream.binance.com` is valid for 24 hours; this one was not closed at the 24-hour mark. The
  recorder reconnects whenever a connection ends, so it relies on neither.
- The three holes came within 92 minutes of 2026-11-29 (20:20 to 21:52). Each time, messages stopped
  arriving, and the WebSocket library's keepalive (a ping every 20 s; the connection is closed when no
  answer comes within 20 s) ended the connection 32, 11 and 8 s after the last message
  (`1011 keepalive ping timeout`). The recorder started a new connection 1 s later; once, that
  connection timed out in its opening handshake (10 s) and the next attempt, 2 s later, succeeded.
  Waiting for the keepalive took 51 of the 79.9 s.
- The PC's Wi-Fi log ([`wlan_events_msi_2026-11-27_30.txt`](docs/wlan_events_msi_2026-11-27_30.txt))
  shows no disconnection during the recording. Whether the internet connection or Binance stalled is
  not identified: two clock requests timed out in the short connections between the holes, and one
  clock request of the first connection failed to resolve `api.binance.com` (DNS), at a time the next
  batch of hours will show.
- Clock ([`windows_time_events_msi_2026-11-27_30.txt`](docs/windows_time_events_msi_2026-11-27_30.txt)):
  Windows stepped the always-on PC's clock by −1,318 ms on 2026-11-29 at 14:00:17, 39.6 h after the
  manual sync of 2026-11-27 22:26:07 (+2,237 ms, before the recording started): the clock had gained
  1.32 s, about 33 ms per hour (≈ 9 ppm). It went from 14:00:18.70 back to 14:00:17.39, inside the
  same hour, so no line went into the previous hour's file. The other logged changes were of 0 to 1 ms.
  As for the laptop, this matters for latency only.

## Two independent captures of the same streams ([`capture_comparison_2026-11-27.txt`](docs/capture_comparison_2026-11-27.txt))

Since 2026-11-27 22:40:29 the recorder runs on a second, always-on PC (`msi` in the report). The
laptop that recorded so far (`huawei`) kept recording until 2026-11-28 00:01, so the same streams
were recorded twice: on two PCs of the same home network, each with its own WebSocket connection.
`compare_captures.py` compares the two raw logs directly, with no ETL in between:

- a depth event is identified by its first and last update id `(U, u)`, a trade by its trade id;
  messages are compared through 128-bit BLAKE2b digests of the raw message and of each field;
- a message that only one capture has, within the ids both captures span, is classified: the other
  capture was not connected (a hole between its sessions), a gap inside one of the other's sessions
  (a real loss), or other event boundaries (`[U, u]` ranges that intersect without being equal).

Window: the hour files `2026-11-27T22` and `2026-11-27T23`; messages in both from E = 22:40:29.614 to
23:59:59.814 (79.5 min). Each capture was a single session without update-id or trade-id gaps.
Neither PC's clock was stepped during the window
([`windows_time_events_2026-11-27.txt`](docs/windows_time_events_2026-11-27.txt)): the always-on PC
was synchronized at 22:26:07 (+2,237 ms), and the laptop's only clock change in those hours came at
01:16, after its recorder had stopped (the time restored from the hardware clock after sleep).

| | Depth events | Trades |
|---|---|---|
| In both captures | 47,196 | 88,519 |
| In the window, only in one capture (hole, loss or other boundaries) | 0 | 0 |
| Event pairs whose `[U, u]` intersect without being equal | 0 | – |
| Raw message identical byte for byte | 46,994 (99.57 %) | 80,331 (90.75 %) |
| Messages with a different field | 202, only `E` | 8,188, only `E` |
| `E` difference where it differs (`huawei` − `msi`) | −1 to +7 ms, median +1 | −1 to +4 ms, median +1 |

- **Nothing lost, nothing changed:** in the common window, every message of one capture is in the
  other; the bid and ask levels of all 47,196 depth events and every trade field except `E` are
  identical.
- **The same event boundaries on both connections:** the 100 ms batches carry the same `(U, u)`. Two
  captures can therefore be merged by update id and trade id to fill each other's holes (not done yet).
- **`E` is not the same on both connections:** it differs by a few ms in 0.43 % of the depth events
  and 9.25 % of the trades. It is not an identifier across connections; `(U, u)` and the trade id
  are. A difference of at most 7 ms is small next to the 100 ms batches.

Latency of the same messages on both PCs, corrected with each PC's own clock samples (the method of
`clock.py`). Both PCs used the same network, so a difference comes from the PCs and their links to
the router, not from the route to Binance.

| | `huawei` | `msi` |
|---|---|---|
| Clock samples, of which good (RTT <= min + 20 ms) | 119, 111 | 80, 6 |
| Clock offset (median), drift | +1,557.2 ms, +74.9 ms/h | −28.1 ms, −24.9 ms/h |
| Depth `rx − E` corrected, p50 / p99 | 120 / 132 ms | 112 / 134 ms |
| p50 bounds without the symmetric-path assumption | [−1, 242] ms | [−2, 228] ms |
| Depth events with a correction (a good sample within 10 min) | 100.0 % | 88.4 % |

- Receive time of the same depth event, `huawei` − `msi`, corrected: p10 −1.7, p50 7.4, p90 10.7 ms
  (p1 −7.5, p99 16.8). The spread is small; the constant part is not identifiable (p50 bounds
  [−229.3, 244.2] ms), so the clock samples cannot tell which PC receives a message first.
- Trades have the same centre (p10 −6.7, p50 5.2, p90 10.8 ms) but wide tails: p1 −229.6 and p99
  241.6 ms, close to one REST round trip (minimum RTT 225–235 ms). Their origin is not investigated.
- The laptop's corrected p50 (120 ms) and drift (+74.9 ms/h, about 20 ppm) are close to those of
  2026-11-25 (120 ms; 73.8 to 75.9 ms/h).
  The always-on PC's REST round trips vary more (RTT p50 287 ms, min 225 ms), so only 6 of its 80
  samples pass the 20 ms filter.
- One minute of 80 had a latency spike (max − median of `rx − E` > 500 ms within a minute of exchange
  time): 22:58, on the laptop only (724 ms; 269 ms on the always-on PC).

## C++ engine: agreement and speed

### Agreement with the Python reference ([`crosscheck_top1000.txt`](docs/crosscheck_top1000.txt))

On the 24 hours (853,159 events), the Python reference and four C++ engines (vector book, map book, and
the price ladder with windows of 2^16 and 2^18 ticks) give identical results: every session result and
all 139 snapshot checks with their complete mismatch lists, at 1000 levels per side (278,000 levels
compared, 344 mismatches, all untracked). The status and the top of book (best bid and ask with their
quantities) after each of the 853,159 events are identical across the C++ engines, and equal to the
Python reference at the 8,531 applied events sampled for it.

The 10 best levels of each side ([`crosscheck_depth10.txt`](docs/crosscheck_depth10.txt), the same
24 hours with `--depth 10`): after each of the 853,159 events, the prices and quantities of the 10
best bids and asks are identical across the four C++ engines, and equal to the Python reference at the
8,532 events sampled for it (every 100th event, whatever its status: 8,531 with a book, and one while
the book was not synced, all zeros). The results shared with `crosscheck_top1000.txt` are the same.

### Speed ([`benchmark.txt`](docs/benchmark.txt))

Intel Core Ultra 5 125H laptop, Windows 11, MSVC 19.44 release build, Python 3.14; plugged in, Windows
power mode "Best performance", the recorder running in the background. Data already in memory (Parquet
reading not timed); median of 3 runs after a warm-up run. The per-event times come from a separate run
with a clock around each event (resolution 100 ns).

All 24 hours (853,159 events, 44,064,700 level updates):

| Engine | Time | Level updates/s | ns per update | Per event p50 / p99 / p99.9 |
|---|---|---|---|---|
| C++, sorted `std::vector` book | 13.834 s | 3.19 M | 313.9 | 4.70 / 131.40 / 275.70 µs |
| C++, `std::map` book | 4.551 s | 9.68 M | 103.3 | 2.50 / 38.40 / 69.90 µs |
| C++, price ladder, 2^12 ticks | 1.924 s | 22.90 M | 43.7 | 0.90 / 20.60 / 44.60 µs |
| C++, price ladder, 2^14 ticks | 1.056 s | 41.73 M | 24.0 | 0.60 / 10.20 / 25.80 µs |
| C++, price ladder, 2^16 ticks | 0.638 s | 69.08 M | 14.5 | 0.40 / 4.50 / 11.70 µs |
| **C++, price ladder, 2^18 ticks (default)** | 0.560 s | 78.69 M | 12.7 | 0.30 / 4.10 / 9.00 µs |

The default ladder is 8.1× faster than the map book and 24.7× faster than the vector book, with a
per-event p99 of 4.10 µs instead of 38.40 and 131.40 µs.

**Where the slowest events come from** (`bench.py` section 3). Each timed event is counted in the first
of these classes that applies: a session sync (the book loaded from a REST snapshot), a snapshot check
(100 levels per side), an event in which a ladder window moved, or none of these. Times in µs:

| Engine | Sync, 7 events: median / max | Check, 139 events: median | Window moved: events, median / max | Other events: p99.9 / max |
|---|---|---|---|---|
| C++, sorted `std::vector` book | 125.9 / 213.9 | 9.6 | – | 275.70 / 2771.2 |
| C++, `std::map` book | 629.6 / 952.5 | 10.1 | – | 69.80 / 323.0 |
| C++, price ladder, 2^16 ticks | 377.2 / 533.5 | 6.4 | 347, 40.6 / 158.8 | 9.70 / 298.6 |
| C++, price ladder, 2^18 ticks | 185.3 / 226.8 | 6.7 | 13, 202.6 / 323.7 | 8.80 / 137.6 |

- The session sync, once per connection, loads 5000 levels per side from the snapshot. The map book
  pays a tree insert for every level; the 2^16 ladder for every level more than 491.5 USDT behind the
  best price, while the 2^18 ladder puts most of the snapshot in its array.
- A window move costs O(W): a 2^18 move costs more than a 2^16 move, but happens in 13 events instead
  of 347.
- The maxima of the other events, 138–329 µs for the map and the ladders, fall on ordinary events at
  different times in each engine, one of them with only 18 level updates: most likely the operating
  system interrupting the thread, not the data structure. The vector is the exception: its slowest
  event, 400 level updates at 2026-11-25 13:46:04, was its slowest in each of the three runs of this
  benchmark, so its 2,771 µs is a real cost of the vector's shifts, not noise.

**Why the vector loses.** "A sorted vector beats a tree" holds when changes happen near the end of the
vector. Profiling the 44,064,232 applied level updates shows that here they do not: 35.3 % insert a
new price level and 35.2 % erase one (18.3 % change a quantity, 11.3 % remove a level that is not in
the book), and an insert or erase has on average 275 better levels above it (46.7 % between 10 and 99,
34.3 % between 100 and 999). In a vector ordered with the best price last, each of them shifts that
many 16-byte elements, about 4.3 KiB, in a book of about 7,100 bid and 6,300 ask levels. The tree pays
a few pointer hops instead.

**Against the Python reference** (first 2 hours, 63,392 events): Python 0.265 s, C++ map 0.198 s (1.3×
faster), C++ vector 0.677 s (0.4×), C++ price ladder 2^18 0.026 s (10.3× faster). This is not a
like-for-like language comparison: the Python reference keeps each side in an unordered dict (O(1) per
update) and never computes the top of book per event, while the C++ engines keep the levels in price
order and output the top of book after every event. The ladder keeps that order almost for free.

## Limitations

- L2 data only: no queue position or price-time priority (to be modelled in the simulator).
- A snapshot shows at most 5000 levels per side: deeper levels that do not change after sync are
  unknown (the *untracked* mismatches above). Research features will use the top levels.
- After a sequence gap the book would wait for the next snapshot, up to 10 min (no gap occurred here).
- One connection per PC: every reconnect leaves a hole (81.2 s for 4 reconnects in the 24 h window;
  79.9 s in 3 holes in the always-on PC's first 49.58 h).
  Captures from two PCs could fill each other's holes (their event boundaries are identical), but
  none are merged yet; the two captures overlap only for 79.5 minutes of one night, on one network.
- Clock: the absolute one-way latency is uncertain by about ±RTT/2 (≈ ±120 ms) from the clock samples
  alone; clock samples exist only from 21:46 on 2026-11-25; the PC clock drifts about 20 ppm and was
  stepped twice in the window. `clock.py` interpolates linearly between good samples, so a future step
  would be smeared over the interval between the two samples around it (minutes); such steps can be
  located with the event log or the per-minute medians in `explore.py`.
- `rx_ns` is distorted by stalls of up to about 20 s.
- The recorder writes through a 64 KiB buffer: a crash can lose the last buffered lines (the ETL and
  the checker skip a truncated last line).
- One symbol, one venue, three full days so far (2026-11-25 and 2026-11-26 from the laptop, 2026-11-28
  from the always-on PC): nothing here is yet a statistical result about markets.
- Speed was measured on one laptop with the recorder running; per-event timings have the 100 ns
  resolution of the Windows clock. The timings depend on the machine's state: in a power-saving state
  every engine, the Python reference included, ran markedly slower, and the process was not pinned to a
  core type on this CPU, which has performance and efficiency cores. The run above (plugged in, power
  mode "Best performance") agrees within 1 % with the first benchmark (commit 897586a) for the vector
  and map books.
- Price ladder: a window move and a sync cost O(W) (the array is moved or cleared, 2 MiB per side);
  the window size is a compile-time constant chosen for BTCUSDT's tick and price; deep levels stay in a
  `std::map`; `probe()` (profiling only) and listing every level are O(W).
- Every hour of the laptop's recording is now converted. The 24 h reports in `docs/` are reproduced
  with `--from 2026-11-24T23 --to 2026-11-25T22` (or `--max-files 24`); this was checked for `replay.py`,
  `clock.py` and `explore.py`: the same output apart from the line naming the hours and the wall time.

## Repository layout

| Path | Role |
|---|---|
| `recorder.py` | asyncio recorder: WebSocket depth + trades, REST snapshots (a failed one is retried within seconds, rate limits respected), clock samples, reconnection with backoff |
| `check_continuity.py` | sequence continuity per session, holes between sessions, logged errors, raw latency (reads raw logs) |
| `compare_captures.py` | two raw captures of the same streams (two PCs): messages in both or in one only (hole, loss, other event boundaries), byte and field comparison, latency of the same messages on both PCs |
| `etl.py` | raw logs → Parquet tables, one file per table per UTC hour |
| `compress_raw.py` | gzip finished raw hours, verified, to save disk space |
| `explore.py` | DuckDB queries: row counts, gaps cross-check, trades, errors, latency spikes, clock steps |
| `book.py` | reference L2 book (two dicts) and top-N comparison with a snapshot |
| `replay.py` | per-session sync / gap / resync state machine, snapshot validation, mismatch classification |
| `days.py` | data quality per UTC day: time and book coverage, holes, sequence gaps, snapshot checks |
| `clock.py` | clock offset from the samples, drift, corrected latency with bounds |
| `cpp/include/lob/book.hpp` | C++ L2 book: integer ticks and lots; sorted vector, `std::map` or price-ladder sides |
| `cpp/include/lob/replay.hpp` | C++ version of the replay state machine; the top of book, or the k best levels per side, after every event; optional timing and depth profiling |
| `cpp/src/bindings.cpp` | pybind11 module `lobcpp` |
| `cpp/tests/test_book.cpp` | C++ unit tests: every container against a deliberately naive book; the ladder's window moves and invariants, with tiny windows; the replay engine's level output, by hand |
| `cpp/CMakeLists.txt` | build of the tests and of the module |
| `bookdata.py` | Parquet → integer NumPy arrays for the C++ engine |
| `crosscheck.py` | runs the Python reference and the C++ engines (vector, map, price ladder 2^16 and 2^18) on the same data and checks that they agree; with `--depth k`, also on the k best levels per side after every event |
| `bench.py` | speed of the engines on in-memory data; per-event times split by sync, snapshot check and window move; profile of where the updates land, in levels and in ticks |
| `features.py` | features per applied depth event from the C++ engine's best levels and the trades (quotes, spread, weighted mid, depth imbalance, order flow imbalance per level, trade flow), split into runs, one Parquet file per UTC day of `E` |
| `check_trades.py` | accounts for every trade against the feature files: inside a run (it must add up to the trades the features counted), before the first or after the last row of its session, between two runs, or in a session that never synced |
| `ofi_regression.py` | order flow imbalance against the mid-price change over 10 s intervals of `E`, per day: level 1 and 10 levels, in and out of sample |
| `tests/` | pytest: the recorder's snapshot retry policy (fake HTTP session); book operations and comparison; sync, gap/resync, stale events, validation and mismatch classification; end-to-end raw log → ETL → Parquet → replay on a synthetic market with a known true book; clock offset recovery, path-asymmetry bias, drift, interpolation; C++ books and replay against the Python reference on scenarios, random multi-session streams and Parquet, also for the k best levels per side after every event; two synthetic captures with holes, changed fields, split and shifted event boundaries, gaps, duplicates and known clock offsets; the hour windows of the reports; per-day intervals cut at midnight, and two sessions across midnight with a hole and a sequence gap; the features per event by hand, against a naive per-event reference on random streams, and end to end from raw logs to one Parquet file per day; the trade accounting against a count in Python and by hand; the OFI regression's intervals against a loop and its least squares against closed forms |
| `docs/` | the reports quoted above |
| `data/` | raw logs, Parquet and features of both PCs: `raw/`, `parquet/` and `features/` (laptop), `raw_msi/`, `parquet_msi/` and `features_msi/` (always-on PC); git-ignored |

Reports in `docs/` and the commands that produced them:

| Report | Command |
|---|---|
| `continuity_report.txt` | `python check_continuity.py` on the 24 raw hour files |
| `explore_report.txt` | `python explore.py --from 2026-11-24T23 --to 2026-11-25T22` |
| `replay_top100.txt` | `python replay.py --max-files 24` |
| `replay_top1000.txt`, `validation_top1000.csv` | `python replay.py --max-files 24 --top 1000 --csv docs\validation_top1000.csv` |
| `replay_top5000.txt`, `validation_top5000.csv` | `python replay.py --max-files 24 --top 5000 --csv docs\validation_top5000.csv` |
| `clock_report.txt` | `python clock.py --from 2026-11-24T23 --to 2026-11-25T22` |
| `clock_report_slack40.txt` | `python clock.py --slack-ms 40 --from 2026-11-24T23 --to 2026-11-25T22` |
| `crosscheck_top1000.txt` | `python crosscheck.py --max-files 24 --top 1000` |
| `crosscheck_depth10.txt` | `python crosscheck.py --from 2026-11-24T23 --to 2026-11-25T22 --top 1000 --depth 10` |
| `benchmark.txt` | `python bench.py --max-files 24` (plugged in, power mode "Best performance") |
| `windows_time_events.txt` | `Get-WinEvent` on the System log, Kernel-General event 1 (times in the `TimeCreated` lines are local, UTC+1; message language: Turkish) |
| `capture_comparison_2026-11-27.txt` | `python compare_captures.py --a data\raw --label-a huawei --b data\raw_msi --label-b msi` (the always-on PC's hours copied to `data\raw_msi`) |
| `windows_time_events_2026-11-27.txt` | the same `Get-WinEvent` command on both PCs, 8 hours back |
| `days_huawei.txt` | `python days.py --top 1000 --from 2026-11-24T23 --to 2026-11-27T23` |
| `windows_time_events_2026-11-25_28.txt` | the same `Get-WinEvent` command on the laptop with `StartTime=[datetime]'2026-11-25 19:00'` (local time) |
| `days_msi.txt` | `python days.py --parquet data\parquet_msi --top 1000` (the first batch of the always-on PC's hours, `2026-11-27T22` to `2026-11-28T23`) |
| `features_huawei.txt` | `python features.py` (all the laptop's converted hours, `2026-11-24T23` to `2026-11-27T23`) |
| `trades_check_huawei.txt` | `python check_trades.py`, after the run of `features.py` above |
| `explore_2026-11-27T14.txt` | `python explore.py --from 2026-11-27T14 --to 2026-11-27T14` (the hour of the session that never synced) |
| `ofi_regression_huawei.txt` | `python ofi_regression.py`, after the run of `features.py` on all the laptop's hours |
| `continuity_msi_2026-11-30.txt` | `python check_continuity.py data\raw\BTCUSDT\*.log*` on the always-on PC, 2026-11-30 at 00:15 (all its hours) |
| `windows_time_events_msi_2026-11-27_30.txt` | the same `Get-WinEvent` command on the always-on PC with `StartTime=[datetime]'2026-11-27 23:00'` (local time; messages in English) |
| `wlan_events_msi_2026-11-27_30.txt` | `Get-WinEvent` on the log `Microsoft-Windows-WLAN-AutoConfig/Operational`, events 8001 (connected), 8002 (failed to connect) and 8003 (disconnected), from 2026-11-27 23:00 local time, on the always-on PC |

## References

- Binance, *How to manage a local order book correctly*, Spot API documentation, WebSocket streams:
  https://developers.binance.com/en/docs/products/spot/web-socket-streams
- F. Cristian, "Probabilistic clock synchronization", *Distributed Computing* 3 (1989).
- R. Cont, A. Kukanov, S. Stoikov, "The price impact of order book events", *Journal of Financial
  Econometrics* 12 (2014).
- K. Xu, M. D. Gould, S. D. Howison, "Multi-level order-flow imbalance in a limit order book",
  *Market Microstructure and Liquidity* 4 (3–4), 1950011; arXiv:1907.06230 (2019).
- M. Avellaneda, S. Stoikov, "High-frequency trading in a limit order book", *Quantitative Finance* 8 (2008).
- S. Stoikov, "The micro-price: a high-frequency estimator of future prices", *Quantitative Finance* 18 (2018).