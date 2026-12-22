"""
Crypto Market Explorer — Professional Financial Analytics Dashboard (Light Mode).

Luồng dữ liệu (giữ nguyên):
  Alpaca Crypto API -> pipeline/price_producer.py -> Redpanda (crypto-prices)
    -> Apache Flink, cửa sổ TUMBLE 1 phút (ddl.sql) -> Redpanda (market-metrics-1m)
    -> Streamlit (file này)

Chạy trong thư mục part3 (đã kích hoạt ..\\.venv):
    streamlit run app_dashboard.py
"""
import pandas as pd
import streamlit as st

from explorer.analytics import (
    FLAT_THRESHOLD_PCT,
    build_comparison_series,
    compute_market_pulse,
    compute_overview,
    compute_system_health,
    detect_market_anomalies,
    filter_common_window,
    select_price_frame,
)
from explorer.charts import build_anomaly_chart, build_comparison_chart, build_price_chart
from explorer.config import (
    BOOTSTRAP_SERVERS,
    EXPECTED_FLINK_JOB,
    FLINK_UI_URL,
    METRICS_TOPIC,
    MIN_ANOMALY_HISTORY,
    PALETTE,
    PRICES_TOPIC,
    STALE_DATA_SECONDS,
    SYMBOLS,
    TIMEFRAME_OPTIONS,
    fmt_duration_s,
    fmt_pct,
    fmt_price,
    fmt_usd,
)
from explorer.data_source import fetch_explorer_snapshot
from explorer.ui import (
    get_base_css,
    render_activity_item,
    render_header,
    render_kpi_card,
    render_market_pulse_card,
)

st.set_page_config(
    page_title="Crypto Market Explorer",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)
st.markdown(get_base_css(), unsafe_allow_html=True)


@st.cache_data(ttl=5, show_spinner="Đang tải dữ liệu thị trường từ Redpanda...")
def load_snapshot():
    return fetch_explorer_snapshot()


def fmt_time(ts, pattern: str = "%d/%m %H:%M") -> str:
    return ts.strftime(pattern) if ts is not None and pd.notna(ts) else "—"


def _style_change_col(val):
    if pd.isna(val):
        return f"color: {PALETTE['muted']};"
    if val > FLAT_THRESHOLD_PCT:
        return f"color: {PALETTE['up']}; font-weight: 600;"
    if val < -FLAT_THRESHOLD_PCT:
        return f"color: {PALETTE['down']}; font-weight: 600;"
    return f"color: {PALETTE['muted']};"


# ----------------------------------------------------------------------------
# Sidebar — Điều khiển tập trung (ngoài fragment để giữ state ổn định)
# ----------------------------------------------------------------------------
with st.sidebar:
    st.markdown(f"<div class='cme-title' style='margin-bottom:0.2rem;'>Bảng điều khiển</div>", unsafe_allow_html=True)
    st.caption("Bộ lọc áp dụng cho toàn bộ không gian phân tích.")

    selected_symbol = st.selectbox("Coin trọng tâm (Price Explorer)", SYMBOLS, key="pe_symbol")
    window_label = st.selectbox("Khoảng thời gian", list(TIMEFRAME_OPTIONS), index=2, key="ctrl_window_label")

    st.divider()
    st.markdown("**Biểu đồ & Chỉ báo**")
    candles = st.toggle("Biểu đồ nến (Candlestick)", value=True, key="pe_candles")
    show_vol = st.toggle("Hiển thị Volume", value=True, key="pe_vol")
    show_sma = st.toggle("SMA-20", value=True, key="pe_sma")
    show_rsi = st.toggle("RSI-14", value=True, key="pe_rsi")

    st.divider()
    st.markdown("**Làm mới dữ liệu**")
    auto_refresh = st.toggle("Tự động làm mới", value=True, key="ctrl_auto_refresh")
    refresh_s = st.slider("Chu kỳ làm mới UI (giây)", 10, 120, 30, 5, key="ctrl_refresh_s")
    if st.button("Làm mới ngay", width="stretch", key="ctrl_refresh_now"):
        st.cache_data.clear()
        st.rerun()
    st.caption("Làm mới UI ≠ tần suất dữ liệu. Pipeline hiện tổng hợp nến **1 phút**.")

    sys_sidebar_slot = st.empty()


def _render_dashboard_body(
    selected_window_label: str,
    focus_symbol: str,
    use_candles: bool,
    use_vol: bool,
    use_sma: bool,
    use_rsi: bool,
) -> None:
    snapshot = load_snapshot()
    market_df, data_mode = select_price_frame(snapshot["prices"], snapshot["metrics"])
    health = compute_system_health(snapshot, SYMBOLS)
    window_df, win_start, win_end = filter_common_window(
        market_df, TIMEFRAME_OPTIONS[selected_window_label]
    )
    overview, base_ts = compute_overview(window_df, SYMBOLS)
    pulse = compute_market_pulse(overview, selected_window_label)

    # Compact System Monitor ở cuối sidebar
    rp_text = "Kết nối" if health["redpanda_online"] else "Mất kết nối"
    fl_text = health["flink_job_state"]
    sys_sidebar_slot.markdown(
        f"""
        <div class="cme-sys-box">
          <div style="font-weight:700;color:{PALETTE['navy']};margin-bottom:0.25rem;">System Monitor</div>
          <div class="cme-sys-row"><span>Redpanda</span><strong>{rp_text}</strong></div>
          <div class="cme-sys-row"><span>Flink Job</span><strong>{fl_text}</strong></div>
          <div class="cme-sys-row"><span>Nến cuối</span><span>{fmt_time(health['latest_price_time'], '%H:%M')} ({fmt_duration_s(health['price_age_s'])})</span></div>
          <div class="cme-sys-row"><span>Độ trễ Flink</span><span>{fmt_duration_s(health['latency_s'])}</span></div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    # Header gọn, chuyên nghiệp
    is_live = health["redpanda_online"] and health["flink_job_state"] == "RUNNING" and data_mode == "flink_1m"
    status_label = "LIVE · CONNECTED" if is_live else ("CONNECTED · FALLBACK" if health["redpanda_online"] else "DISCONNECTED")
    updated_str = fmt_time(health["latest_price_time"], "%d/%m %H:%M") + f" (UI {snapshot['fetched_at']:%H:%M:%S})"
    st.markdown(render_header(is_live, status_label, updated_str, selected_window_label), unsafe_allow_html=True)

    for w in health["warnings"]:
        st.warning(w, icon="⚠️")

    if data_mode == "empty":
        st.error(
            f"Chưa có dữ liệu trong `{PRICES_TOPIC}` / `{METRICS_TOPIC}`. "
            "Hãy kiểm tra Docker (Redpanda, Flink) và đảm bảo `pipeline/price_producer.py` đang chạy."
        )
        return

    tab_a, tab_b, tab_c, tab_d, tab_e = st.tabs([
        "Market Overview",
        "Price Explorer",
        "Market Comparison",
        "Market Activity",
        "System Monitor",
    ])

    # ========================================================================
    # TAB A — MARKET OVERVIEW
    # ========================================================================
    with tab_a:
        valid_ov = (
            overview[overview["comparable"] & overview["change_pct"].notna()]
            if "comparable" in overview.columns
            else pd.DataFrame()
        )
        up_cnt = int((valid_ov["change_pct"] > FLAT_THRESHOLD_PCT).sum()) if not valid_ov.empty else 0
        down_cnt = int((valid_ov["change_pct"] < -FLAT_THRESHOLD_PCT).sum()) if not valid_ov.empty else 0
        tracked_cnt = int((overview["bars"] > 0).sum()) if "bars" in overview.columns else 0

        notable_sym, notable_delta, notable_tone = "—", "Chưa đủ dữ liệu", "muted"
        if not valid_ov.empty:
            abs_idx = valid_ov["change_pct"].abs().idxmax()
            notable_row = valid_ov.loc[abs_idx]
            notable_sym = notable_row["symbol"]
            notable_delta = fmt_pct(notable_row["change_pct"])
            notable_tone = "up" if notable_row["change_pct"] > 0 else ("down" if notable_row["change_pct"] < 0 else "muted")

        k1, k2, k3, k4 = st.columns(4)
        k1.markdown(
            render_kpi_card("Số coin theo dõi", f"{tracked_cnt} / {len(SYMBOLS)}", f"Cửa sổ: {selected_window_label}"),
            unsafe_allow_html=True,
        )
        k2.markdown(
            render_kpi_card("Coin tăng giá", str(up_cnt), f"Trên {len(valid_ov)} coin đủ dữ liệu", "up" if up_cnt > 0 else "muted"),
            unsafe_allow_html=True,
        )
        k3.markdown(
            render_kpi_card("Coin giảm giá", str(down_cnt), f"Trên {len(valid_ov)} coin đủ dữ liệu", "down" if down_cnt > 0 else "muted"),
            unsafe_allow_html=True,
        )
        k4.markdown(
            render_kpi_card("Biến động nổi bật", notable_sym, notable_delta, notable_tone),
            unsafe_allow_html=True,
        )

        pulse_note = (
            f"Mốc so sánh chung: {fmt_time(base_ts)} → {fmt_time(win_end)} (UTC+7)."
            if base_ts is not None and win_end is not None
            else ""
        )
        st.markdown(
            render_market_pulse_card(pulse["headline"], pulse["details"], pulse_note),
            unsafe_allow_html=True,
        )

        st.markdown(f"<div class='cme-section-title'>Bảng thị trường ({selected_window_label})</div>", unsafe_allow_html=True)
        if "last_price" in overview.columns:
            tbl = pd.DataFrame({
                "Symbol": overview["symbol"],
                "Latest Price": overview["last_price"].map(fmt_price),
                "Change (%)": overview["change_pct"],
                "Volume (USD)": overview["quote_volume_usd"].map(fmt_usd),
                "Latest Update": overview["last_time"].map(fmt_time),
                "Status": overview["status"],
            })
            styled = tbl.style.map(_style_change_col, subset=["Change (%)"])
            st.dataframe(
                styled,
                hide_index=True,
                width="stretch",
                column_config={
                    "Change (%)": st.column_config.NumberColumn(format="%+.3f%%"),
                },
            )
            if overview.get("gaps", pd.Series(dtype=int)).fillna(0).sum() > 0:
                st.caption("Lưu ý: một số khoảng trống dữ liệu (> 3 phút) đã được loại khỏi phép tính biến động.")

    # ========================================================================
    # TAB B — PRICE EXPLORER
    # ========================================================================
    with tab_b:
        coin = window_df[window_df["symbol"] == focus_symbol].sort_values("time")
        available_tf = ["1 phút"] if data_mode in ("flink_1m", "raw_prices_fallback") else []

        top_l, top_m, top_r = st.columns([2.2, 1.4, 2.4])
        with top_l:
            st.markdown(f"<div class='cme-section-title' style='margin-top:0;'>{focus_symbol} · Khám phá giá</div>", unsafe_allow_html=True)
            st.caption(f"Khung tổng hợp: **{available_tf[0] if available_tf else '—'}** (1s/5s chưa hỗ trợ trên nguồn Alpaca miễn phí)")
        with top_m:
            if not coin.empty:
                last = coin.iloc[-1]
                row = overview.loc[overview["symbol"] == focus_symbol].iloc[0]
                chg_val = row.get("change_pct")
                tone = "up" if pd.notna(chg_val) and chg_val > 0 else ("down" if pd.notna(chg_val) and chg_val < 0 else "muted")
                st.markdown(
                    render_kpi_card("Giá hiện tại", fmt_price(last["close"]), fmt_pct(chg_val), tone),
                    unsafe_allow_html=True,
                )
            else:
                st.markdown(render_kpi_card("Giá hiện tại", "—", "Chưa có dữ liệu"), unsafe_allow_html=True)
        with top_r:
            if not coin.empty:
                last = coin.iloc[-1]
                rsi_txt = f"{last['rsi_14']:.1f}" if pd.notna(last["rsi_14"]) else "—"
                sma_txt = fmt_price(last["sma_20"]) if pd.notna(last["sma_20"]) else "—"
                st.markdown(
                    render_kpi_card(
                        "Chỉ báo & Khối lượng (nến cuối)",
                        f"RSI {rsi_txt} · SMA20 {sma_txt}",
                        f"Volume: {last['volume']:,.6f} ({fmt_usd(last['quote_volume_usd'])})",
                    ),
                    unsafe_allow_html=True,
                )

        if coin.empty:
            st.info(f"Chưa có dữ liệu cho `{focus_symbol}` trong {selected_window_label.lower()}.")
        else:
            if (use_sma or use_rsi) and coin["sma_20"].isna().all():
                st.caption("SMA-20 / RSI-14 chưa hiển thị vì Flink chưa xuất dữ liệu cho mã này.")
            st.plotly_chart(build_price_chart(coin, use_candles, use_sma, use_rsi, use_vol), width="stretch")

            c_tbl, c_guide = st.columns([1.45, 1])
            with c_tbl:
                with st.expander("Bảng OHLCV 1 phút (20 nến gần nhất)", expanded=True):
                    t = coin.sort_values("time", ascending=False).head(20)
                    st.dataframe(
                        pd.DataFrame({
                            "Thời gian": t["time"].dt.strftime("%d/%m %H:%M"),
                            "Open": t["open"],
                            "High": t["high"],
                            "Low": t["low"],
                            "Close": t["close"],
                            "Avg (OHLC4)": t["avg_price"],
                            "Volume": t["volume"],
                        }),
                        hide_index=True,
                        width="stretch",
                        height=280,
                    )
            with c_guide:
                with st.expander("Giải thích nhanh các chỉ báo (dành cho người mới)", expanded=False):
                    st.markdown(
                        "- **OHLCV:** Giá Mở (**O**pen), Cao nhất (**H**igh), Thấp nhất (**L**ow), Đóng (**C**lose) và Khối lượng (**V**olume) trong 1 phút; **Avg (OHLC4)** là trung bình 4 mức giá.\n"
                        "- **SMA-20:** Đường trung bình trượt 20 nến gần nhất, giúp nhìn xu hướng ngắn hạn mượt hơn.\n"
                        "- **RSI-14:** Thang `0–100` phản ánh sức mạnh tương đối của các nhịp tăng/giảm trong 14 nến gần nhất (`>70` tăng mạnh, `<30` giảm mạnh).\n"
                        "- *Chỉ mang tính mô tả dữ liệu lịch sử, không phải khuyến nghị mua/bán.*"
                    )

    # ========================================================================
    # TAB C — MARKET COMPARISON
    # ========================================================================
    with tab_c:
        norm, cmp_base, cmp_excluded = build_comparison_series(window_df, SYMBOLS)
        if cmp_excluded:
            st.warning(f"Coin thiếu/trễ dữ liệu (không đưa vào đường chuẩn hóa): {', '.join(cmp_excluded)}.")

        if norm.empty:
            st.info("Chưa đủ dữ liệu chung giữa ít nhất 2 đồng coin để so sánh công bằng.")
        else:
            c_ctrl, c_k1, c_k2 = st.columns([1.6, 1.2, 1.2])
            with c_ctrl:
                as_index = (
                    st.radio("Chế độ chuẩn hóa", ["% thay đổi", "Chỉ số (mốc = 100)"], horizontal=True, key="cmp_mode")
                    != "% thay đổi"
                )
                st.caption(f"Mốc cơ sở chung: **{fmt_time(cmp_base, '%d/%m %H:%M')}** (không nội suy dữ liệu thiếu).")
            valid_cmp = overview[overview["comparable"] & overview["change_pct"].notna()] if "comparable" in overview.columns else pd.DataFrame()
            with c_k1:
                if not valid_cmp.empty:
                    top_r = valid_cmp.loc[valid_cmp["change_pct"].idxmax()]
                    st.markdown(render_kpi_card("Dẫn đầu kỳ", top_r["symbol"], fmt_pct(top_r["change_pct"]), "up"), unsafe_allow_html=True)
            with c_k2:
                vol_r = valid_cmp.dropna(subset=["volatility_pct"])
                if not vol_r.empty:
                    mv = vol_r.loc[vol_r["volatility_pct"].idxmax()]
                    st.markdown(render_kpi_card("Dao động mạnh nhất", mv["symbol"], f"σ = {mv['volatility_pct']:.3f}% / phút", "muted"), unsafe_allow_html=True)

            st.plotly_chart(build_comparison_chart(norm, as_index), width="stretch")

            st.markdown("<div class='cme-section-title'>Bảng xếp hạng hiệu suất &amp; mức độ biến động</div>", unsafe_allow_html=True)
            rank_df = overview.sort_values("change_pct", ascending=False, na_position="last")
            rank_tbl = pd.DataFrame({
                "Symbol": rank_df["symbol"],
                "Status": rank_df["status"],
                "Change (%)": rank_df["change_pct"],
                "Volatility σ 1p (%)": rank_df["volatility_pct"],
                "Volume (USD)": rank_df["quote_volume_usd"].map(fmt_usd),
                "Bars": rank_df["bars"],
            })
            st.dataframe(
                rank_tbl.style.map(_style_change_col, subset=["Change (%)"]),
                hide_index=True,
                width="stretch",
                column_config={
                    "Change (%)": st.column_config.NumberColumn(format="%+.3f%%"),
                    "Volatility σ 1p (%)": st.column_config.NumberColumn(format="%.3f%%"),
                },
            )

    # ========================================================================
    # TAB D — MARKET ACTIVITY (ACTIVITY FEED)
    # ========================================================================
    with tab_d:
        st.caption(
            "Phát hiện biến động giá, biên độ hoặc khối lượng bất thường dựa trên Z-score so với 30 nến liền trước. "
            "Chỉ cung cấp thông tin mô tả, không phải tín hiệu mua/bán."
        )
        s1, s2, s3 = st.columns(3)
        z_thr = s1.slider("Ngưỡng Z-score giá / biên độ", 2.0, 5.0, 3.0, 0.25, key="act_z")
        min_move = s2.slider("Biến động tối thiểu (%)", 0.05, 1.0, 0.15, 0.05, key="act_min")
        vz_thr = s3.slider("Ngưỡng Z-score khối lượng", 2.0, 6.0, 3.5, 0.25, key="act_vz")

        events, diag = detect_market_anomalies(market_df, SYMBOLS, z_thr, min_move, vz_thr)
        if not events.empty and win_start is not None:
            events = events[events["time"] >= win_start]

        if diag["insufficient_history"]:
            st.warning(f"Chưa đủ {MIN_ANOMALY_HISTORY + 1} nến để đánh giá: {', '.join(diag['insufficient_history'])}.")
        if diag["volume_unavailable"]:
            st.info(f"Bỏ qua đột biến khối lượng cho {', '.join(diag['volume_unavailable'])} (ít nến có khối lượng > 0).")

        if events.empty:
            st.success(f"Không ghi nhận biến động bất thường nào trong {selected_window_label.lower()} với ngưỡng hiện tại.")
        else:
            counts = events.groupby("symbol").size()
            default_idx = SYMBOLS.index(counts.idxmax()) if counts.idxmax() in SYMBOLS else 0
            pick = st.selectbox("Xem chi tiết trên biểu đồ", SYMBOLS, index=default_idx, key="act_pick")
            coin = window_df[window_df["symbol"] == pick]
            st.plotly_chart(build_anomaly_chart(coin, events[events["symbol"] == pick], pick), width="stretch")

            st.markdown(f"<div class='cme-section-title'>Activity Feed ({len(events)} sự kiện)</div>", unsafe_allow_html=True)
            feed_html = "".join(
                render_activity_item(
                    r["time"].strftime("%d/%m %H:%M"),
                    r["symbol"],
                    r["type"],
                    r["severity"],
                    r["value"],
                    r["z_score"],
                    r["description"],
                )
                for _, r in events.head(25).iterrows()
            )
            st.markdown(feed_html, unsafe_allow_html=True)

    # ========================================================================
    # TAB E — SYSTEM MONITOR
    # ========================================================================
    with tab_e:
        m1, m2, m3, m4 = st.columns(4)
        m1.markdown(
            render_kpi_card("Redpanda", f"{snapshot['redpanda']['broker_count']} brokers" if health["redpanda_online"] else "Offline", "Kafka-compatible bus", "up" if health["redpanda_online"] else "down"),
            unsafe_allow_html=True,
        )
        m2.markdown(
            render_kpi_card("Apache Flink", health["flink_job_state"], EXPECTED_FLINK_JOB, "up" if health["flink_job_state"] == "RUNNING" else "down"),
            unsafe_allow_html=True,
        )
        m3.markdown(
            render_kpi_card("Tuổi dữ liệu giá", fmt_duration_s(health["price_age_s"]), f"Ngưỡng cảnh báo: {STALE_DATA_SECONDS}s"),
            unsafe_allow_html=True,
        )
        m4.markdown(
            render_kpi_card("Độ trễ Flink (trung vị)", fmt_duration_s(health["latency_s"]), "Từ đóng cửa sổ đến Redpanda"),
            unsafe_allow_html=True,
        )

        col_l, col_r = st.columns(2)
        with col_l:
            st.markdown("<div class='cme-section-title'>Topic Redpanda</div>", unsafe_allow_html=True)
            st.dataframe(
                pd.DataFrame([{
                    "Topic": mt["topic"],
                    "Trạng thái": "Sẵn sàng" if mt["exists"] else "Thiếu",
                    "Partitions": mt["partitions"],
                    "Tổng message": mt["total_messages"],
                    "Đã đọc": mt["read_messages"],
                } for mt in (snapshot["price_meta"], snapshot["metric_meta"])]),
                hide_index=True,
                width="stretch",
            )
        with col_r:
            st.markdown("<div class='cme-section-title'>Job trên Apache Flink</div>", unsafe_allow_html=True)
            if snapshot["flink"]["online"]:
                jobs = sorted(snapshot["flink"]["jobs"], key=lambda j: (j.get("state") != "RUNNING", -(j.get("start-time") or 0)))
                st.dataframe(
                    pd.DataFrame([{
                        "Tên job": j.get("name"),
                        "Trạng thái": j.get("state"),
                        "Thời gian chạy": fmt_duration_s((j.get("duration") or 0) / 1000),
                        "Tasks": f"{j.get('tasks', {}).get('running', 0)}/{j.get('tasks', {}).get('total', 0)}",
                    } for j in jobs]),
                    hide_index=True,
                    width="stretch",
                )
            else:
                st.error(f"Không truy cập được {FLINK_UI_URL}/jobs/overview")

        st.markdown("<div class='cme-section-title'>Độ phủ dữ liệu theo đồng coin</div>", unsafe_allow_html=True)
        ps = health["per_symbol"]
        st.dataframe(
            pd.DataFrame({
                "Symbol": ps["symbol"],
                "Status": ps["status"],
                "Raw Price Bars": ps["price_bars"],
                "Flink 1m Bars": ps["metric_bars"],
                "Latest Price": ps["last_price_time"].map(lambda x: fmt_time(x, "%d/%m %H:%M")),
                "Latest Flink Window": ps["last_metric_time"].map(lambda x: fmt_time(x, "%d/%m %H:%M")),
                "Data Age": ps["age_s"].map(fmt_duration_s),
            }),
            hide_index=True,
            width="stretch",
        )


run_every_arg = refresh_s if auto_refresh else None
st.fragment(run_every=run_every_arg)(_render_dashboard_body)(
    window_label, selected_symbol, candles, show_vol, show_sma, show_rsi
)
