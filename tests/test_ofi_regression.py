"""Tests for ofi_regression.py: the intervals against a plain loop (run starts, stalls with empty intervals,
E going back, a missing level, an empty side); an exact linear relation recovered exactly although the
mid jumps at every run start; least squares, HC1 standard errors and R2 against closed forms; the command
line on synthetic day files."""
import math
import sys

import numpy as np
import pytest

import features
import ofi_regression

MIDNIGHT_MS = (1_767_225_600 + 86_400) * 1000        # 2026-01-02T00:00:00Z


def make_rows(seed, n=6000, beta=0.8, noise=0.0, levels=10, runs=(0, 1500, 3200), stalls=((800, 25_000),),
              t0=MIDNIGHT_MS, jump=50.0):
    """Feature rows of one day: one row per 100 ms of E (plus the stalls: (row, ms) added to E from that row
    on), OFI per level random; the mid (ticks) moves by beta * ofi_1 (+ noise) at each row, and by `jump`
    ticks at each run start (where the OFI is missing, as in features.py)."""
    rng = np.random.default_rng(seed)
    e = t0 + np.arange(n, dtype=np.int64) * 100
    for row, ms in stalls:
        e[row:] += ms
    run_start = np.zeros(n, bool)
    run_start[list(runs)] = True
    ofi = rng.normal(0, 1, (n, levels)).round(8)
    ofi[run_start] = np.nan
    step = np.where(run_start, jump, beta * np.nan_to_num(ofi[:, 0]) + noise * rng.normal(size=n))
    mid_ticks = 6_000_000 + np.cumsum(step)
    rows = {"event_ms": e, "run_start": run_start, "mid": mid_ticks / 100,
            "bid_qty": rng.uniform(0.5, 3, n), "ask_qty": rng.uniform(0.5, 3, n)}
    for m in range(levels):
        rows[f"ofi_{m + 1}"] = ofi[:, m]
    return rows


def loop_intervals(rows, seconds, levels):
    """Plain-loop version of ofi_regression.intervals."""
    clock, top = [], None
    for e in rows["event_ms"].tolist():
        top = e if top is None else max(top, e)
        clock.append(top)
    groups = {}
    for i, c in enumerate(clock):
        groups.setdefault(c // (seconds * 1000), []).append(i)
    out = []
    for k, idx in sorted(groups.items()):
        if idx[0] == 0 or any(rows["run_start"][j] for j in idx):
            continue
        dp = (rows["mid"][idx[-1]] - rows["mid"][idx[0] - 1]) * 100
        if math.isnan(dp):
            continue
        sums = []
        for m in range(1, levels + 1):
            vals = [rows[f"ofi_{m}"][j] for j in idx]
            s = 0.0
            for v in vals:
                s += v
            sums.append(float("nan") if any(math.isnan(v) for v in vals) else s)
        out.append((k * seconds * 1000, dp, sums))
    return out


@pytest.mark.parametrize("seed,runs", [(0, (0, 1500, 3200)), (1, (1500, 3200)), (2, (0, 4100))])
def test_intervals_against_a_loop(seed, runs):
    """runs without 0: the day file starts inside a run (the usual case at midnight), whose previous row is
    in the previous file: the first interval must not be used either."""
    rows = make_rows(seed, noise=0.3, runs=runs)
    e = rows["event_ms"]
    i = 2000 + int(np.flatnonzero(e[2000:] % 10_000 == 0)[0])
    e[i + 1] -= 250                                     # E goes back across the start of an interval
    rows["ofi_7"][2500] = np.nan                        # a missing 7th level
    rows["mid"][4000] = np.nan                          # an empty side
    for seconds, levels in ((10, 10), (1, 3), (30, 10)):
        start, dp, ofi = ofi_regression.intervals(rows, seconds, levels)
        want = loop_intervals(rows, seconds, levels)
        assert start.tolist() == [w[0] for w in want]
        np.testing.assert_allclose(dp, [w[1] for w in want], rtol=0, atol=1e-6)
        np.testing.assert_allclose(ofi, np.array([w[2] for w in want]).reshape(-1, levels), rtol=1e-12, atol=1e-12)
    start, dp, ofi = ofi_regression.intervals(rows, 10, 10)
    assert np.isnan(ofi[:, 6]).sum() == 1 and not np.isnan(ofi[:, 0]).any()
    # the stall of 25 s leaves two 10 s intervals without rows; the first interval is never used
    assert (np.diff(start) == 30_000).sum() >= 1 and start[0] > rows["event_ms"][0]


def test_an_exact_relation_is_recovered_exactly():
    """dP = 0.8 * OFI(1) with no noise: slope 0.8, intercept 0, R2 1, also out of sample; the other levels
    get 0. Intervals with a run start would add the jumps of 50 ticks and spoil all of it."""
    rows = make_rows(1, n=20_000, runs=(0, 4000, 9000, 15_000), stalls=((6000, 42_000), (12_000, 15_500)))
    _, dp, ofi = ofi_regression.intervals(rows, 10, 10)
    coef, se, r2 = ofi_regression.ols(dp, ofi[:, :1])
    assert coef[1] == pytest.approx(0.8, abs=1e-9) and abs(coef[0]) < 1e-7 and r2 == pytest.approx(1, abs=1e-12)
    coef_m, _, r2_m = ofi_regression.ols(dp, ofi)
    assert coef_m[1] == pytest.approx(0.8, abs=1e-9) and np.abs(coef_m[2:]).max() < 1e-9 and r2_m == pytest.approx(1, abs=1e-12)
    other = make_rows(2, n=8000)
    _, dp2, ofi2 = ofi_regression.intervals(other, 10, 10)
    assert ofi_regression.r2(coef, dp2, ofi2[:, :1]) == pytest.approx(1, abs=1e-12)


def test_least_squares_by_hand():
    """y on x with an intercept: slope Sxy / Sxx; HC1 slope variance n / (n - 2) * sum (x - mean)^2 e^2 / Sxx^2;
    R2 = squared correlation."""
    x = np.array([0.0, 1.0, 2.0, 3.0, 5.0])
    y = np.array([1.0, 2.0, 4.0, 4.0, 7.5])
    coef, se, r2 = ofi_regression.ols(y, x[:, None])
    sxx = ((x - x.mean()) ** 2).sum()
    slope = ((x - x.mean()) * (y - y.mean())).sum() / sxx
    resid = y - (y.mean() - slope * x.mean()) - slope * x
    hc1 = len(x) / (len(x) - 2) * (((x - x.mean()) ** 2) * resid ** 2).sum() / sxx ** 2
    assert coef[1] == pytest.approx(slope) and coef[0] == pytest.approx(y.mean() - slope * x.mean())
    assert se[1] == pytest.approx(math.sqrt(hc1)) and r2 == pytest.approx(np.corrcoef(x, y)[0, 1] ** 2)
    # out of sample: other coefficients on the same data, R2 around the data's own mean
    pred = 0.5 + 1.2 * x
    want = 1 - ((y - pred) ** 2).sum() / ((y - y.mean()) ** 2).sum()
    assert ofi_regression.r2(np.array([0.5, 1.2]), y, x[:, None]) == pytest.approx(want)


def test_command_line_on_day_files(tmp_path, monkeypatch, capsys):
    out = tmp_path / "features" / "BTCUSDT"
    day = features.DAY_MS
    depths = []
    for i, (seed, n) in enumerate(((3, 30_000), (4, 30_000), (5, 900), (6, 30_000), (7, 60))):
        rows = make_rows(seed, n=n, noise=0.5, runs=(0, n // 2), stalls=(), t0=MIDNIGHT_MS + i * day)
        if i == 3:
            rows["ofi_7"][1234] = np.nan                   # one interval lacks a level: not in the multi-level fit
        depths.append(np.mean((rows["bid_qty"] + rows["ask_qty"]) / 2))
        features.write_day(out, MIDNIGHT_MS // day + i, rows)
    monkeypatch.setattr(sys, "argv", ["ofi_regression.py", "--features", str(tmp_path / "features")])
    ofi_regression.main()
    lines = capsys.readouterr().out.splitlines()
    days = [x.split() for x in lines if x.startswith("2026-01-0")]
    assert [d[0] for d in days] == ["2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05", "2026-01-06"]
    first, second, tiny, last, empty = days
    assert empty[1] == empty[7] == "0" and empty[3] == "-"   # 6 s of rows: no usable interval, depth still shown
    # columns: day, intervals, depth, b, (s.e.), R2 level 1, oos, intervals (all levels), R2 levels, oos
    assert first[6] == "-" and first[9] == "-"                # no fit before the first day
    assert float(second[6]) > 0.5 and float(second[9]) > 0.5  # with the first day's coefficients
    assert int(tiny[1]) < 100 and tiny[3] == tiny[5] == tiny[8] == "-"   # too few intervals: no fit
    assert float(last[6]) > 0.5                               # with the second day's (the tiny day has none)
    for d in (first, second, last):
        assert float(d[3]) == pytest.approx(0.8, abs=0.05) and 0.5 < float(d[5]) < float(d[8]) + 0.05
    for d in (second, last):                                   # in sample is the best R2 a linear fit can get
        assert float(d[6]) < float(d[5]) and float(d[9]) < float(d[8])
    assert [float(d[2]) for d in days] == [round(x, 2) for x in depths]
    assert int(last[7]) == int(last[1]) - 1 and int(first[7]) == int(first[1])
    pooled = next(x for x in lines if x.startswith("all days"))
    assert float(pooled.split()[3]) == pytest.approx(0.8, abs=0.03)     # "all days", intervals, b (no depth)
    assert "m=10:" in lines[lines.index("all days, multi-level fit, b_m in ticks per BTC (s.e.):") + 1]
