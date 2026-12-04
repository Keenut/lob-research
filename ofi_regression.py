r"""ofi_regression.py: the contemporaneous relation between order flow imbalance and price changes
(Cont, Kukanov and Stoikov 2014), per UTC day, on the feature files of features.py.

Usage (PowerShell, from the repo root, after python features.py):
    python ofi_regression.py                                  # data\features
    python ofi_regression.py --features data\features_msi     # the always-on PC
    python ofi_regression.py --seconds 30 --min-intervals 500

The exchange time E is cut into intervals of --seconds (10 s, as in Cont et al.). For an interval with
rows:
    dP      = mid of its last row - mid of the row just before its first row, in ticks (0.01 USDT)
    OFI(m)  = the sum of ofi_m over its rows, in BTC
Each row's OFI measures the book changes since the row before it, so OFI(m) covers exactly the time over
which dP is measured. An interval is used only if none of its rows starts a run (so the row before it
belongs to the same run) and dP and OFI are not missing. The first interval of each day file is never
used (the row before it is in the previous file); intervals without rows give no observation.

Per day, ordinary least squares with an intercept:
    level 1    dP = a + b * OFI(1)                    b in ticks per BTC, robust (HC1) standard error
    levels     dP = a + sum of b_m * OFI(m), m = 1..--levels (the multi-level OFI of Xu, Gould and Howison)
R2 in sample, and out of sample with the coefficients of the previous day that had a fit: a multi-level
fit always gains in-sample R2 from its extra coefficients; the previous day's coefficients show whether
the relation holds on data they were not fitted to. Last line: one fit over all the days' intervals.
Also the mean depth at the best quotes, (bid_qty + ask_qty) / 2 over the rows: Cont et al. found the
slope b inversely proportional to the depth.
This explains the price change DURING an interval by the order flow of the same interval: a
description, not a prediction (which may use only the flow before the interval).
"""
import argparse
from pathlib import Path

import numpy as np

import bookdata


def intervals(rows, seconds=10, levels=10):
    """The usable intervals of one day's feature rows (in event order): (start of each interval as E in ms,
    dP in ticks, OFI as an intervals x levels array in BTC, NaN where a row of the interval lacks it)."""
    clock = np.maximum.accumulate(rows["event_ms"])   # non-decreasing, so each interval's rows are contiguous
    k = clock // (seconds * 1000)
    if len(k) == 0:
        return np.zeros(0, np.int64), np.zeros(0), np.zeros((0, levels))
    first = np.flatnonzero(np.r_[True, k[1:] != k[:-1]])        # first row of each interval with rows
    last = np.r_[first[1:], len(k)] - 1
    ofi = np.column_stack([rows[f"ofi_{m}"] for m in range(1, levels + 1)])
    missing = np.isnan(ofi)
    sums = np.add.reduceat(np.where(missing, 0.0, ofi), first, axis=0)
    sums[np.add.reduceat(missing.astype(np.int64), first, axis=0) > 0] = np.nan
    run_starts = np.add.reduceat(rows["run_start"].astype(np.int64), first)
    use = (first > 0) & (run_starts == 0)
    first, last, sums = first[use], last[use], sums[use]
    mid = rows["mid"] * bookdata.PRICE_SCALE
    dp = mid[last] - mid[first - 1]
    keep = ~np.isnan(dp)
    return k[first][keep] * seconds * 1000, dp[keep], sums[keep]


def ols(y, x):
    """Least squares of y on [1, x] (x: n x p). Returns (coefficients, HC1 standard errors, R2)."""
    X = np.column_stack([np.ones(len(y)), x])
    coef, *_ = np.linalg.lstsq(X, y, rcond=None)
    resid = y - X @ coef
    n, k = X.shape
    inv = np.linalg.inv(X.T @ X)
    cov = inv @ ((X * resid[:, None] ** 2).T @ X) @ inv * n / (n - k)
    return coef, np.sqrt(np.diag(cov)), r2(coef, y, x)


def r2(coef, y, x):
    """1 - residual sum of squares / total sum of squares of y around its own mean, for the given coefficients."""
    resid = y - np.column_stack([np.ones(len(y)), x]) @ coef
    dev = y - y.mean()
    return 1 - (resid @ resid) / (dev @ dev)


def read_day(path, levels):
    import pyarrow.parquet as pq

    cols = ["event_ms", "run_start", "mid", "bid_qty", "ask_qty"] + [f"ofi_{m}" for m in range(1, levels + 1)]
    t = pq.read_table(path, columns=cols)
    return {c: t.column(c).to_numpy(zero_copy_only=False) for c in cols}   # null -> NaN in float columns


def cell(x, width, spec=".3f"):
    """x formatted with spec, right-aligned in width characters; '-' when there is no value."""
    return f"{'-' if x is None else format(x, spec):>{width}}"


def main():
    ap = argparse.ArgumentParser(description="OFI and price changes over short intervals, per UTC day")
    ap.add_argument("--symbol", default="BTCUSDT")
    ap.add_argument("--features", type=Path, default=Path("data/features"))
    ap.add_argument("--seconds", type=int, default=10, help="length of an interval of E (default 10)")
    ap.add_argument("--levels", type=int, default=10, help="OFI levels of the multi-level fit (default 10)")
    ap.add_argument("--min-intervals", type=int, default=100, help="fewest intervals for a fit (default 100)")
    a = ap.parse_args()
    files = sorted((a.features / a.symbol).glob("*.parquet"))
    if not files:
        print(f"no feature files in {a.features / a.symbol} (run python features.py first)")
        return
    print(f"{a.features / a.symbol}: {len(files)} days, intervals of {a.seconds} s of E, {a.levels} levels\n")
    print(f"{'day':10} {'intervals':>9} {'depth BTC':>9} {'b ticks/BTC':>11} {'(s.e.)':>8} {'R2 lvl 1':>8} "
          f"{'oos':>6} {'intervals':>9} {'R2 lvls':>7} {'oos':>6}")
    prev1 = prev_m = None
    pooled1, pooled_m = [], []
    for path in files:
        rows = read_day(path, a.levels)
        _, dp, ofi = intervals(rows, a.seconds, a.levels)
        depth = float(np.nanmean((rows["bid_qty"] + rows["ask_qty"]) / 2)) if len(rows["mid"]) else float("nan")
        ok1 = ~np.isnan(ofi[:, 0])
        okm = ~np.isnan(ofi).any(axis=1)
        b = se = r2_1 = oos1 = r2_m = oosm = None
        if ok1.sum() >= a.min_intervals:
            y, x = dp[ok1], ofi[ok1, :1]
            coef, err, r2_1 = ols(y, x)
            b, se = coef[1], err[1]
            oos1 = r2(prev1, y, x) if prev1 is not None else None
            prev1 = coef
            pooled1.append((y, x))
        if okm.sum() >= a.min_intervals:
            y, x = dp[okm], ofi[okm]
            coef, _, r2_m = ols(y, x)
            oosm = r2(prev_m, y, x) if prev_m is not None else None
            prev_m = coef
            pooled_m.append((y, x))
        print(f"{path.stem:10} {int(ok1.sum()):>9,} {depth:>9.2f} {cell(b, 11)} "
              f"{'(' + cell(se, 0) + ')':>8} {cell(r2_1, 8)} {cell(oos1, 6)} "
              f"{int(okm.sum()):>9,} {cell(r2_m, 7)} {cell(oosm, 6)}")
    if pooled1:
        y, x = np.concatenate([p[0] for p in pooled1]), np.concatenate([p[1] for p in pooled1])
        coef, err, r2_1 = ols(y, x)
        line = (f"{'all days':10} {len(y):>9,} {'':>9} {coef[1]:>11.3f} {'(' + format(err[1], '.3f') + ')':>8} "
                f"{r2_1:>8.3f} {'':>6}")
        if pooled_m:
            ym, xm = np.concatenate([p[0] for p in pooled_m]), np.concatenate([p[1] for p in pooled_m])
            coef_m, err_m, r2_m = ols(ym, xm)
            line += f" {len(ym):>9,} {r2_m:>7.3f}"
        print(line)
        if pooled_m:
            print("\nall days, multi-level fit, b_m in ticks per BTC (s.e.):")
            print("  " + "  ".join(f"m={m}: {coef_m[m]:.3f} ({err_m[m]:.3f})" for m in range(1, a.levels + 1)))
    print(f"""
intervals   {a.seconds} s intervals of E used for the level-1 fit (none of their rows starts a run); the second
            'intervals' column: those with all {a.levels} levels present, for the multi-level fit
depth BTC   mean of (bid_qty + ask_qty) / 2 over the day's rows
b           slope of dP (ticks) on OFI at level 1 (BTC), with an intercept; s.e. robust to heteroskedasticity (HC1)
R2, oos     in sample; out of sample with the coefficients of the previous day that had a fit
            (fits need at least {a.min_intervals} intervals; '-' otherwise)""")


if __name__ == "__main__":
    main()
