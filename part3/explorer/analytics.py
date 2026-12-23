"""Market analytics computed only from real OHLCV data of the pipeline (no synthetic numbers)."""
from typing import Any

import numpy as np
import pandas as pd

from .config import (
    EXPECTED_FLINK_JOB,
    GAP_TOLERANCE_MIN,
    LOCAL_TZ,
    MIN_ANOMALY_HISTORY,
    STALE_DATA_SECONDS,
    fmt_pct,
    fmt_usd,
)

FLAT_THRESHOLD_PCT = 0.01  # |thay đổi| < 0.01% được xem là đi ngang
MIN_COMPARISON_BARS = 2    # tối thiểu 2 nến để tính được % biến động
MIN_COVERAGE_RATIO = 0.5   # tối thiểu 50% độ dài thời gian so với trung vị nhóm


# ----------------------------------------------------------------------------
# Chuẩn bị dữ liệu
# ----------------------------------------------------------------------------
def select_price_frame(prices: pd.DataFrame, metrics: pd.DataFrame) -> tuple[pd.DataFrame, str]:
    """
    Ưu tiên dữ liệu đã được Flink tổng hợp (market-metrics-1m).
    Nếu Flink chưa xuất bản ghi nào thì dùng tạm nến thô crypto-prices (không có SMA/RSI).
    """
    if not metrics.empty:
        ohlc4 = (metrics["open_price"] + metrics["high_price"] + metrics["low_price"] + metrics["close_price"]) / 4.0
        df = pd.DataFrame({
            "symbol": metrics["symbol"],
            "time": metrics["window_start_dt"],      # mốc mở nến, khớp cách vẽ của crypto-prices
            "open": metrics["open_price"],
            "high": metrics["high_price"],
            "low": metrics["low_price"],
            "close": metrics["close_price"],
            "avg_price": metrics["avg_price"] if "avg_price" in metrics.columns else ohlc4,
            "volume": metrics.get("volume", pd.Series(0.0, index=metrics.index)).fillna(0.0),
            "sma_20": metrics.get("sma_20", np.nan),
            "rsi_14": metrics.get("rsi_14", np.nan),
            "bar_count": metrics.get("bar_count", 1),
            "processing_latency_s": metrics.get("processing_latency_s", np.nan),
        })
        df["quote_volume_usd"] = df["volume"] * df["close"]
        df["bar_range_pct"] = (df["high"] - df["low"]) / df["open"].where(df["open"] > 0) * 100.0
        df = df.dropna(subset=["symbol", "time", "close"]).sort_values("time").reset_index(drop=True)
        return df, "flink_1m"

    if not prices.empty:
        df = prices.copy()
        df["avg_price"] = (df["open"] + df["high"] + df["low"] + df["close"]) / 4.0
        df["sma_20"] = np.nan
        df["rsi_14"] = np.nan
        df["bar_count"] = 1
        df["processing_latency_s"] = np.nan
        return df, "raw_prices_fallback"

    return pd.DataFrame(), "empty"


def filter_common_window(df: pd.DataFrame, minutes: int | None):
    """Cắt cùng một cửa sổ thời gian cho mọi mã, kết thúc tại nến mới nhất."""
    if df.empty:
        return df, None, None
    end_ts = df["time"].max()
    if minutes is None:
        return df.copy(), df["time"].min(), end_ts
    start_ts = end_ts - pd.Timedelta(minutes=minutes)
    return df[df["time"] >= start_ts].copy(), start_ts, end_ts


def _with_returns(sub: pd.DataFrame) -> pd.DataFrame:
    """Lợi suất 1 phút; bỏ các lợi suất bắc qua khoảng trống dữ liệu để tránh số liệu sai."""
    sub = sub.sort_values("time").copy()
    sub["gap_min"] = sub["time"].diff().dt.total_seconds() / 60.0
    sub["return_pct"] = sub["close"].pct_change() * 100.0
    sub.loc[sub["gap_min"] > GAP_TOLERANCE_MIN, "return_pct"] = np.nan
    return sub


def _comparable_symbols_and_base(
    df: pd.DataFrame, symbols: list[str]
) -> tuple[list[str], pd.Timestamp | None, dict[str, str]]:
    """
    Xác định các đồng đủ điều kiện so sánh công bằng và mốc cơ sở chung của chúng.
    Một đồng thiếu/trễ nến sẽ bị tách riêng (không kéo tụt mốc cơ sở của các đồng còn lại).
    """
    reasons: dict[str, str] = {}
    if df.empty:
        return [], None, {s: "Chưa có dữ liệu" for s in symbols}

    candidates: list[tuple[str, pd.Timestamp, pd.Timestamp, float, int]] = []
    for sym in symbols:
        sub = df[df["symbol"] == sym]
        if sub.empty:
            reasons[sym] = "Chưa có dữ liệu"
            continue
        n_bars = len(sub)
        if n_bars < MIN_COMPARISON_BARS:
            reasons[sym] = f"Thiếu dữ liệu ({n_bars} nến < {MIN_COMPARISON_BARS})"
            continue
        t_min, t_max = sub["time"].min(), sub["time"].max()
        span_s = (t_max - t_min).total_seconds()
        candidates.append((sym, t_min, t_max, span_s, n_bars))

    if not candidates:
        return [], None, reasons

    median_span = float(np.median([c[3] for c in candidates]))
    comparable: list[str] = []
    for sym, t_min, t_max, span_s, _ in candidates:
        if median_span > 0 and span_s < MIN_COVERAGE_RATIO * median_span:
            reasons[sym] = "Không đủ dải thời gian để so sánh chung"
        else:
            comparable.append(sym)
            reasons[sym] = "Đủ dữ liệu"

    if not comparable:
        return [], None, reasons

    # Mốc cơ sở chung = thời điểm sớm nhất >= max(first_time) mà mọi đồng đủ điều kiện đều có nến thật
    latest_start = max(df.loc[df["symbol"] == s, "time"].min() for s in comparable)
    sub_cmp = df[(df["symbol"].isin(comparable)) & (df["time"] >= latest_start)]
    counts_by_ts = sub_cmp.groupby("time")["symbol"].nunique()
    common_ts = counts_by_ts[counts_by_ts == len(comparable)].index
    if len(common_ts) < MIN_COMPARISON_BARS:
        # Nếu một đồng trễ ở cuối làm mất hoàn toàn giao điểm, lùi về từng cặp theo latest_start
        return comparable, latest_start, reasons
    return comparable, common_ts.min(), reasons


# ----------------------------------------------------------------------------
# A. Market Overview
# ----------------------------------------------------------------------------
def compute_overview(df: pd.DataFrame, symbols: list[str]) -> tuple[pd.DataFrame, pd.Timestamp | None]:
    """KPI từng mã. Chỉ các đồng đủ điều kiện mới tính % thay đổi từ mốc cơ sở chung."""
    comparable, base_ts, reasons = _comparable_symbols_and_base(df, symbols)
    comparable_set = set(comparable)
    rows = []
    for sym in symbols:
        sub = df[df["symbol"] == sym] if not df.empty else pd.DataFrame()
        status = reasons.get(sym, "Chưa có dữ liệu")
        if sub.empty:
            rows.append({"symbol": sym, "bars": 0, "comparable": False, "status": status})
            continue
        sub = _with_returns(sub)
        last = sub.iloc[-1]
        rets = sub["return_pct"].dropna()
        change_pct = np.nan
        if sym in comparable_set and base_ts is not None:
            base_rows = sub[sub["time"] == base_ts]
            if base_rows.empty:
                base_rows = sub[sub["time"] >= base_ts]
            if not base_rows.empty:
                base_close = float(base_rows.iloc[0]["close"])
                if base_close > 0 and last["time"] > base_rows.iloc[0]["time"]:
                    change_pct = (float(last["close"]) / base_close - 1.0) * 100.0
                else:
                    status = "Không đủ mốc chung"
        rows.append({
            "symbol": sym,
            "bars": int(len(sub)),
            "comparable": sym in comparable_set and pd.notna(change_pct),
            "status": status,
            "last_price": float(last["close"]),
            "change_pct": change_pct,
            "high": float(sub["high"].max()),
            "low": float(sub["low"].min()),
            "base_volume": float(sub["volume"].sum()),
            "quote_volume_usd": float(sub["quote_volume_usd"].sum()),
            "nonzero_vol_bars": int((sub["volume"] > 0).sum()),
            "volatility_pct": float(rets.std(ddof=0)) if len(rets) >= 5 else np.nan,
            "avg_range_pct": float(sub["bar_range_pct"].mean()),
            "gaps": int((sub["gap_min"] > GAP_TOLERANCE_MIN).sum()),
            "last_time": last["time"],
        })
    return pd.DataFrame(rows), base_ts


def compute_market_pulse(overview: pd.DataFrame, window_label: str) -> dict[str, Any]:
    """Nhận định mô tả, chỉ tính trên những đồng có đủ dữ liệu hợp lệ."""
    empty = {"headline": "Chưa đủ dữ liệu hợp lệ để tổng hợp trạng thái thị trường.",
             "details": [], "top_gainer": None, "top_loser": None,
             "top_label": "Tăng mạnh nhất", "low_label": "Giảm mạnh nhất",
             "total_quote_vol": np.nan}
    if "change_pct" not in overview.columns or "comparable" not in overview.columns:
        return empty
    valid = overview[overview["comparable"] & overview["change_pct"].notna()]
    excluded = overview[~(overview["comparable"] & overview["change_pct"].notna())]
    if valid.empty:
        return empty

    up = int((valid["change_pct"] > FLAT_THRESHOLD_PCT).sum())
    down = int((valid["change_pct"] < -FLAT_THRESHOLD_PCT).sum())
    flat = len(valid) - up - down
    avg_chg = float(valid["change_pct"].mean())
    n = len(valid)

    if up == n:
        breadth = f"Toàn bộ {n} đồng đủ dữ liệu đều tăng"
    elif down == n:
        breadth = f"Toàn bộ {n} đồng đủ dữ liệu đều giảm"
    elif up > down:
        breadth = f"Thị trường nghiêng về tăng ({up} tăng · {down} giảm · {flat} đi ngang)"
    elif down > up:
        breadth = f"Thị trường nghiêng về giảm ({up} tăng · {down} giảm · {flat} đi ngang)"
    else:
        breadth = f"Thị trường phân hóa ({up} tăng · {down} giảm · {flat} đi ngang)"

    top = valid.loc[valid["change_pct"].idxmax()]
    low = valid.loc[valid["change_pct"].idxmin()]
    top_label = "Tăng mạnh nhất" if top["change_pct"] > 0 else "Giảm ít nhất"
    low_label = "Giảm mạnh nhất" if low["change_pct"] < 0 else "Tăng yếu nhất"
    details = [
        f"{top_label}: **{top['symbol']}** ({fmt_pct(top['change_pct'])}); "
        f"{low_label.lower()}: **{low['symbol']}** ({fmt_pct(low['change_pct'])}).",
        f"Chênh lệch hiệu suất giữa mạnh nhất và yếu nhất: **{top['change_pct'] - low['change_pct']:.2f} điểm %**.",
    ]
    vol_ok = valid.dropna(subset=["volatility_pct"])
    if not vol_ok.empty:
        mv = vol_ok.loc[vol_ok["volatility_pct"].idxmax()]
        calm = vol_ok.loc[vol_ok["volatility_pct"].idxmin()]
        details.append(
            f"Dao động mạnh nhất: **{mv['symbol']}** (σ lợi suất 1 phút = {mv['volatility_pct']:.3f}%); "
            f"ổn định nhất: **{calm['symbol']}** ({calm['volatility_pct']:.3f}%)."
        )
    total_qv = float(overview["quote_volume_usd"].dropna().sum()) if "quote_volume_usd" in overview.columns else np.nan
    zero_vol = valid.loc[valid["nonzero_vol_bars"] == 0, "symbol"].tolist()
    if pd.notna(total_qv) and total_qv > 0:
        top_qv = valid.loc[valid["quote_volume_usd"].idxmax()]
        details.append(
            f"Khối lượng quy đổi ghi nhận: **{fmt_usd(total_qv)}**, tập trung nhiều nhất ở **{top_qv['symbol']}**."
        )
    if zero_vol:
        details.append(f"Nguồn dữ liệu chưa ghi nhận khối lượng cho: {', '.join(zero_vol)}.")
    if not excluded.empty:
        excl_text = ", ".join(f"{r['symbol']} ({r['status']})" for _, r in excluded.iterrows())
        details.append(f"Đã loại khỏi so sánh Market Pulse do thiếu dữ liệu: {excl_text}.")

    return {
        "headline": f"{breadth} trong {window_label.lower()} — trung bình {fmt_pct(avg_chg)}.",
        "details": details,
        "top_gainer": top.to_dict(),
        "top_loser": low.to_dict(),
        "top_label": top_label,
        "low_label": low_label,
        "total_quote_vol": total_qv,
    }


# ----------------------------------------------------------------------------
# C. Market Comparison
# ----------------------------------------------------------------------------
def build_comparison_series(
    df: pd.DataFrame, symbols: list[str]
) -> tuple[pd.DataFrame, pd.Timestamp | None, list[str]]:
    """
    Chuẩn hóa giá các đồng đủ điều kiện về cùng mốc cơ sở (0% / chỉ số 100),
    không tự điền/nội suy dữ liệu giả khi một đồng thiếu nến.
    """
    comparable, base_ts, reasons = _comparable_symbols_and_base(df, symbols)
    excluded = [f"{s} ({reasons[s]})" for s in symbols if s not in comparable]
    if df.empty or base_ts is None or len(comparable) < 2:
        return pd.DataFrame(), None, excluded

    pivot = (
        df[(df["symbol"].isin(comparable)) & (df["time"] >= base_ts)]
        .pivot_table(index="time", columns="symbol", values="close", aggfunc="last")
        .sort_index()
    )
    if pivot.empty or base_ts not in pivot.index:
        return pd.DataFrame(), None, excluded

    base_prices = pivot.loc[base_ts].dropna()
    valid_cols = [c for c in comparable if c in base_prices.index and base_prices[c] > 0]
    if len(valid_cols) < 2:
        return pd.DataFrame(), None, excluded

    pivot = pivot[valid_cols]
    ratio = pivot.divide(base_prices[valid_cols], axis=1)
    out = (
        pd.concat({"return_pct": (ratio - 1.0) * 100.0, "index_100": ratio * 100.0, "close": pivot}, axis=1)
        .stack(level=1, future_stack=False)
        .dropna(subset=["close"])
        .reset_index()
        .rename(columns={"level_1": "symbol"})
    )
    return out, base_ts, excluded


# ----------------------------------------------------------------------------
# D. Market Activity — phát hiện biến động bất thường (chỉ mô tả)
# ----------------------------------------------------------------------------
def detect_market_anomalies(
    df: pd.DataFrame,
    symbols: list[str],
    return_z: float = 3.0,
    min_move_pct: float = 0.15,
    volume_z: float = 3.5,
    rolling_window: int = 30,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """
    So sánh từng nến với baseline của `rolling_window` nến liền trước (không gồm nến hiện tại).
    - Bỏ qua mã chưa đủ MIN_ANOMALY_HISTORY nến.
    - Bỏ qua nến ngay sau khoảng trống dữ liệu.
    - Chỉ xét khối lượng khi nguồn thực sự có đủ nến volume > 0.
    """
    events: list[dict[str, Any]] = []
    diag = {"evaluated": [], "insufficient_history": [], "volume_unavailable": []}

    def _z(series: pd.Series) -> pd.Series:
        base = series.shift(1).rolling(rolling_window, min_periods=MIN_ANOMALY_HISTORY)
        return (series - base.mean()) / base.std(ddof=0).replace(0, np.nan)

    for sym in symbols:
        sub = df[df["symbol"] == sym] if not df.empty else pd.DataFrame()
        if len(sub) < MIN_ANOMALY_HISTORY + 1:
            diag["insufficient_history"].append(sym)
            continue
        diag["evaluated"].append(sym)
        sub = _with_returns(sub)
        sub["ret_z"] = _z(sub["return_pct"])
        sub["rng_z"] = _z(sub["bar_range_pct"])
        vol_ok = int((sub["volume"] > 0).sum()) >= MIN_ANOMALY_HISTORY
        sub["vol_z"] = _z(sub["volume"]) if vol_ok else np.nan
        if not vol_ok:
            diag["volume_unavailable"].append(sym)
        sub = sub[~(sub["gap_min"] > GAP_TOLERANCE_MIN)]

        def _sev(z: float, thr: float) -> str:
            return "Cao" if abs(z) >= thr + 1.0 else "Trung bình"

        price_hits = sub[(sub["ret_z"].abs() >= return_z) & (sub["return_pct"].abs() >= min_move_pct)]
        for _, r in price_hits.iterrows():
            direction = "tăng" if r["return_pct"] > 0 else "giảm"
            events.append({
                "time": r["time"], "symbol": sym, "type": f"Giá {direction} đột biến",
                "severity": _sev(r["ret_z"], return_z), "value": f"{r['return_pct']:+.3f}%",
                "z_score": float(r["ret_z"]), "close_price": float(r["close"]),
                "description": f"Giá thay đổi {r['return_pct']:+.3f}% trong 1 phút, "
                               f"lớn gấp {abs(r['ret_z']):.1f} độ lệch chuẩn so với {rolling_window} nến trước.",
            })

        range_hits = sub[(sub["rng_z"] >= return_z) & (sub["bar_range_pct"] >= min_move_pct)]
        for _, r in range_hits.iterrows():
            events.append({
                "time": r["time"], "symbol": sym, "type": "Biên độ nến mở rộng",
                "severity": _sev(r["rng_z"], return_z), "value": f"{r['bar_range_pct']:.3f}%",
                "z_score": float(r["rng_z"]), "close_price": float(r["close"]),
                "description": f"Khoảng High–Low đạt {r['bar_range_pct']:.3f}% giá mở cửa "
                               f"(Z = +{r['rng_z']:.1f}).",
            })

        if vol_ok:
            # Chỉ xét khi baseline có ít nhất một nửa số nến có khối lượng thật,
            # tránh báo "đột biến" chỉ vì nguồn hiếm khi ghi nhận giao dịch
            nz_ratio = (sub["volume"] > 0).astype(float).shift(1).rolling(rolling_window, min_periods=MIN_ANOMALY_HISTORY).mean()
            vol_hits = sub[(sub["vol_z"] >= volume_z) & (sub["volume"] > 0) & (nz_ratio >= 0.5)]
            for _, r in vol_hits.iterrows():
                events.append({
                    "time": r["time"], "symbol": sym, "type": "Khối lượng tăng đột biến",
                    "severity": _sev(r["vol_z"], volume_z), "value": fmt_usd(r["quote_volume_usd"]),
                    "z_score": float(r["vol_z"]), "close_price": float(r["close"]),
                    "description": f"Khối lượng {r['volume']:.6f} coin (~{fmt_usd(r['quote_volume_usd'])}), "
                                   f"Z = +{r['vol_z']:.1f}.",
                })

    out = pd.DataFrame(events)
    if not out.empty:
        out = out.sort_values("time", ascending=False).reset_index(drop=True)
    return out, diag


# ----------------------------------------------------------------------------
# E. System Monitor
# ----------------------------------------------------------------------------
def compute_system_health(snapshot: dict[str, Any], symbols: list[str]) -> dict[str, Any]:
    now = pd.Timestamp.now(tz=LOCAL_TZ)
    prices, metrics = snapshot["prices"], snapshot["metrics"]
    flink = snapshot["flink"]

    # crypto-prices: ts là mốc MỞ nến 1 phút -> nến hoàn tất ở ts + 1 phút
    last_price_open = prices["time"].max() if not prices.empty else None
    last_metric_end = metrics["window_end_dt"].max() if not metrics.empty else None
    price_age = (now - last_price_open - pd.Timedelta(minutes=1)).total_seconds() if last_price_open is not None else None
    metric_age = (now - last_metric_end).total_seconds() if last_metric_end is not None else None

    latency = None
    if not metrics.empty and "processing_latency_s" in metrics.columns:
        recent = metrics["processing_latency_s"].dropna().tail(25)
        latency = float(recent.median()) if not recent.empty else None

    per_symbol, missing, stale = [], [], []
    for sym in symbols:
        p = prices[prices["symbol"] == sym] if not prices.empty else pd.DataFrame()
        m = metrics[metrics["symbol"] == sym] if not metrics.empty else pd.DataFrame()
        p_last = p["time"].max() if not p.empty else None
        age = (now - p_last - pd.Timedelta(minutes=1)).total_seconds() if p_last is not None else None
        if p_last is None:
            status = "🔴 Thiếu dữ liệu"
            missing.append(sym)
        elif age > STALE_DATA_SECONDS:
            status = "🟠 Dữ liệu cũ"
            stale.append(sym)
        else:
            status = "🟢 Ổn định"
        per_symbol.append({
            "symbol": sym,
            "price_bars": len(p),
            "metric_bars": len(m),
            "last_price_time": p_last,
            "last_metric_time": m["window_end_dt"].max() if not m.empty else None,
            "age_s": age,
            "status": status,
        })

    if not flink["online"]:
        job_state, job_info = "OFFLINE", None
    else:
        matches = [j for j in flink["jobs"] if j.get("name") == EXPECTED_FLINK_JOB]
        running = [j for j in matches if j.get("state") == "RUNNING"]
        job_info = (running or sorted(matches, key=lambda j: -(j.get("start-time") or 0)) or [None])[0]
        job_state = job_info.get("state", "UNKNOWN") if job_info else "NOT_FOUND"

    warnings = []
    if not snapshot["redpanda"]["online"]:
        warnings.append("Không kết nối được Redpanda.")
    if job_state != "RUNNING":
        warnings.append(f"Job Flink `{EXPECTED_FLINK_JOB}`: `{job_state}`.")
    if missing:
        warnings.append(f"Chưa có dữ liệu giá cho: {', '.join(missing)}.")
    if stale:
        warnings.append(f"Dữ liệu giá cũ hơn {STALE_DATA_SECONDS}s: {', '.join(stale)}.")
    if not prices.empty and metrics.empty:
        warnings.append("Flink chưa xuất dữ liệu vào `market-metrics-1m`; đang dùng tạm nến thô.")
    if metric_age is not None and price_age is not None and metric_age - price_age > STALE_DATA_SECONDS:
        warnings.append("Dữ liệu Flink chậm hơn nhiều so với dữ liệu giá thô — kiểm tra job Flink.")

    return {
        "now": now,
        "redpanda_online": snapshot["redpanda"]["online"],
        "flink_online": flink["online"],
        "flink_job_state": job_state,
        "flink_job_info": job_info,
        "latest_price_time": last_price_open,
        "latest_metric_time": last_metric_end,
        "price_age_s": price_age,
        "metric_age_s": metric_age,
        "latency_s": latency,
        "per_symbol": pd.DataFrame(per_symbol),
        "warnings": warnings,
    }
