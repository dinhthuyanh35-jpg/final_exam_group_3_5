"""
Dashboard Streamlit: giá crypto gần thời gian thực + cảm xúc tin tức FinBERT + tín hiệu Flink.

Đọc trực tiếp từ Redpanda (Kafka) 3 topic:
  - crypto-prices   : symbol, ts, open, high, low, close, volume, source
  - market-news     : news_id, symbol, ts, headline, source, sentiment_score, sentiment_label
  - trading-signals : symbol, signal_time, close_price, sma_20, rsi_14, avg_sentiment, signal

Chạy (trong thư mục part3, đã bật .venv):
    streamlit run app_dashboard.py
"""
from datetime import timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import json
import os
import time
import uuid

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv
from plotly.subplots import make_subplots

# ----------------------------------------------------------------------------
# Cấu hình
# ----------------------------------------------------------------------------
load_dotenv(Path(__file__).resolve().parent / "config" / ".env")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
PRICES_TOPIC = os.getenv("PRICES_TOPIC", "crypto-prices")
NEWS_TOPIC = os.getenv("NEWS_TOPIC", "market-news")
SIGNALS_TOPIC = os.getenv("SIGNALS_TOPIC", "trading-signals")
SYMBOLS = [
    s.strip()
    for s in os.getenv(
        "SYMBOLS", "BTC/USD,ETH/USD,SOL/USD,DOGE/USD,XRP/USD"
    ).split(",")
    if s.strip()
] or ["BTC/USD", "ETH/USD", "SOL/USD", "DOGE/USD", "XRP/USD"]

try:
    LOCAL_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
except ZoneInfoNotFoundError:
    # Dự phòng trên Windows nếu chưa cài gói tzdata
    LOCAL_TZ = timezone(timedelta(hours=7))

COLOR = {
    "up": "#26a69a",
    "down": "#ef5350",
    "sma": "#f5a623",
    "rsi": "#7e57c2",
    "sent": "#29b6f6",
    "grid": "rgba(128,128,128,0.22)",
}
SIGNAL_COLOR = {"BUY": "#26a69a", "SELL": "#ef5350", "HOLD": "#9e9e9e"}
LABEL_COLOR = {"POSITIVE": "#26a69a", "NEGATIVE": "#ef5350", "NEUTRAL": "#9e9e9e"}
SIGNAL_BADGE = {"BUY": "🟢 BUY", "SELL": "🔴 SELL", "HOLD": "⚪ HOLD"}
LABEL_BADGE = {"POSITIVE": "🟢 POSITIVE", "NEGATIVE": "🔴 NEGATIVE", "NEUTRAL": "⚪ NEUTRAL"}


def fmt_price(value: float) -> str:
    """Định dạng giá linh hoạt theo độ lớn (BTC 2 số lẻ, DOGE/XRP 4 số lẻ)."""
    if pd.isna(value):
        return "—"
    return f"{value:,.2f}" if abs(value) >= 100 else f"{value:,.4f}"


# ----------------------------------------------------------------------------
# Đọc dữ liệu từ Redpanda / Kafka
# ----------------------------------------------------------------------------
def read_topic(topic: str, max_messages: int = 3000, timeout_s: float = 8.0) -> list[dict]:
    """Đọc tối đa max_messages tin cuối trên mỗi partition của topic."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"dashboard-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "socket.timeout.ms": 3000,
            "session.timeout.ms": 6000,
        }
    )
    rows: list[dict] = []
    try:
        meta = consumer.list_topics(topic, timeout=4.0)
        topic_meta = meta.topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            return rows

        assignments = []
        remaining = 0
        for partition_id in topic_meta.partitions:
            lo, hi = consumer.get_watermark_offsets(
                TopicPartition(topic, partition_id), timeout=4.0
            )
            start = max(lo, hi - max_messages)
            if hi > start:
                assignments.append(TopicPartition(topic, partition_id, start))
                remaining += hi - start

        if not assignments:
            return rows

        consumer.assign(assignments)
        deadline = time.time() + timeout_s
        while remaining > 0 and time.time() < deadline:
            msg = consumer.poll(0.4)
            if msg is None:
                continue
            if msg.error():
                continue
            remaining -= 1
            try:
                payload = json.loads(msg.value().decode("utf-8"))
                if isinstance(payload, dict):
                    rows.append(payload)
            except (ValueError, UnicodeDecodeError, AttributeError):
                continue
    finally:
        consumer.close()
    return rows


def _coerce_numeric(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    for col in cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


@st.cache_data(ttl=5, show_spinner=False)
def load_all(max_messages: int = 3000):
    """Đọc 3 topic và chuẩn hóa thành 3 DataFrame theo giờ Việt Nam (UTC+7)."""
    errors: dict[str, str] = {}

    def safe(topic: str) -> list[dict]:
        try:
            return read_topic(topic, max_messages=max_messages)
        except Exception as exc:  # noqa: BLE001
            errors[topic] = str(exc)
            return []

    prices = pd.DataFrame(safe(PRICES_TOPIC))
    news = pd.DataFrame(safe(NEWS_TOPIC))
    signals = pd.DataFrame(safe(SIGNALS_TOPIC))

    if not prices.empty and {"symbol", "ts", "open", "high", "low", "close"}.issubset(prices.columns):
        prices = _coerce_numeric(prices, ["ts", "open", "high", "low", "close", "volume"])
        prices["time"] = pd.to_datetime(prices["ts"], unit="ms", utc=True, errors="coerce").dt.tz_convert(LOCAL_TZ)
        prices = (
            prices.dropna(subset=["symbol", "time", "open", "high", "low", "close"])
            .sort_values("time")
            .drop_duplicates(["symbol", "ts"], keep="last")
            .reset_index(drop=True)
        )
    else:
        prices = pd.DataFrame()

    if not news.empty and {"symbol", "ts", "headline", "sentiment_score", "sentiment_label"}.issubset(news.columns):
        news = _coerce_numeric(news, ["ts", "sentiment_score"])
        news["time"] = pd.to_datetime(news["ts"], unit="ms", utc=True, errors="coerce").dt.tz_convert(LOCAL_TZ)
        news["sentiment_label"] = news["sentiment_label"].astype(str).str.upper()
        dedup_cols = ["news_id", "symbol"] if "news_id" in news.columns else ["symbol", "ts", "headline"]
        news = (
            news.dropna(subset=["symbol", "time", "sentiment_score"])
            .sort_values("time")
            .drop_duplicates(dedup_cols, keep="last")
            .reset_index(drop=True)
        )
    else:
        news = pd.DataFrame()

    if not signals.empty and {"symbol", "signal_time", "close_price", "sma_20", "rsi_14", "avg_sentiment", "signal"}.issubset(signals.columns):
        signals = _coerce_numeric(signals, ["close_price", "sma_20", "rsi_14", "avg_sentiment"])
        signals["time"] = pd.to_datetime(signals["signal_time"], utc=True, errors="coerce").dt.tz_convert(LOCAL_TZ)
        signals["signal"] = signals["signal"].astype(str).str.upper()
        signals = (
            signals.dropna(subset=["symbol", "time"])
            .sort_values("time")
            .drop_duplicates(["symbol", "time"], keep="last")
            .reset_index(drop=True)
        )
    else:
        signals = pd.DataFrame()

    return prices, news, signals, errors


# ----------------------------------------------------------------------------
# Biểu đồ Plotly
# ----------------------------------------------------------------------------
def price_chart(p: pd.DataFrame, s: pd.DataFrame) -> go.Figure:
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        row_heights=[0.68, 0.32],
        vertical_spacing=0.07,
        subplot_titles=("Giá (nến 1 phút) và SMA-20", "RSI-14"),
    )

    fig.add_trace(
        go.Candlestick(
            x=p["time"],
            open=p["open"],
            high=p["high"],
            low=p["low"],
            close=p["close"],
            name="Giá (OHLC)",
            increasing_line_color=COLOR["up"],
            decreasing_line_color=COLOR["down"],
        ),
        row=1,
        col=1,
    )

    if not s.empty:
        fig.add_trace(
            go.Scatter(
                x=s["time"],
                y=s["sma_20"],
                name="SMA-20",
                line=dict(color=COLOR["sma"], width=2),
            ),
            row=1,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=s["time"],
                y=s["rsi_14"],
                name="RSI-14",
                line=dict(color=COLOR["rsi"], width=2),
            ),
            row=2,
            col=1,
        )
        for level, label in ((30, "Quá bán (30)"), (70, "Quá mua (70)")):
            fig.add_hline(
                y=level,
                line_dash="dot",
                line_color=COLOR["grid"],
                annotation_text=label,
                annotation_position="top left",
                row=2,
                col=1,
            )

        for sig_name, marker_symbol in (("BUY", "triangle-up"), ("SELL", "triangle-down")):
            m = s[s["signal"] == sig_name]
            if not m.empty:
                fig.add_trace(
                    go.Scatter(
                        x=m["time"],
                        y=m["close_price"],
                        mode="markers",
                        name=sig_name,
                        marker=dict(
                            symbol=marker_symbol,
                            size=11,
                            color=SIGNAL_COLOR[sig_name],
                            line=dict(width=1, color="white"),
                        ),
                        hovertemplate=(
                            f"{sig_name}<br>"
                            "Giá: %{y:.4f}<br>"
                            "Thời gian: %{x|%d/%m %H:%M}<extra></extra>"
                        ),
                    ),
                    row=1,
                    col=1,
                )

    fig.update_layout(
        height=560,
        margin=dict(l=10, r=10, t=42, b=10),
        xaxis_rangeslider_visible=False,
        legend=dict(orientation="h", y=1.09),
        hovermode="x unified",
    )
    fig.update_yaxes(range=[0, 100], row=2, col=1)
    fig.update_xaxes(gridcolor=COLOR["grid"])
    fig.update_yaxes(gridcolor=COLOR["grid"])
    return fig


def sentiment_chart(n: pd.DataFrame, s: pd.DataFrame) -> go.Figure:
    fig = go.Figure()

    if not n.empty:
        fig.add_trace(
            go.Scatter(
                x=n["time"],
                y=n["sentiment_score"],
                mode="markers",
                name="Điểm từng tin",
                marker=dict(
                    size=10,
                    color=[LABEL_COLOR.get(x, "#9e9e9e") for x in n["sentiment_label"]],
                    line=dict(width=1, color="white"),
                ),
                text=n["headline"],
                customdata=n["sentiment_label"],
                hovertemplate=(
                    "<b>%{text}</b><br>"
                    "Nhãn: %{customdata}<br>"
                    "Điểm: %{y:+.4f}<br>"
                    "Giờ: %{x|%d/%m %H:%M}<extra></extra>"
                ),
            )
        )

    if not s.empty:
        fig.add_trace(
            go.Scatter(
                x=s["time"],
                y=s["avg_sentiment"],
                name="Trung bình 6 giờ (Flink)",
                line=dict(color=COLOR["sent"], width=2, shape="hv"),
            )
        )

    fig.add_hline(y=0.0, line_color=COLOR["grid"], line_width=1)
    for level, text in ((0.30, "Ngưỡng chặn SELL (+0.30)"), (-0.30, "Ngưỡng chặn BUY (-0.30)")):
        fig.add_hline(
            y=level,
            line_dash="dot",
            line_color=COLOR["grid"],
            annotation_text=text,
            annotation_position="top left",
        )

    fig.update_layout(
        height=340,
        margin=dict(l=10, r=10, t=12, b=10),
        yaxis=dict(range=[-1.05, 1.05], title="Điểm cảm xúc"),
        legend=dict(orientation="h", y=1.13),
    )
    fig.update_xaxes(gridcolor=COLOR["grid"])
    fig.update_yaxes(gridcolor=COLOR["grid"])
    return fig


def build_overview_table(prices: pd.DataFrame, signals: pd.DataFrame) -> pd.DataFrame:
    """Tạo bảng tóm tắt trạng thái hiện tại của toàn bộ 5 mã crypto."""
    rows = []
    for sym in SYMBOLS:
        p = prices[prices["symbol"] == sym] if not prices.empty else pd.DataFrame()
        s = signals[signals["symbol"] == sym] if not signals.empty else pd.DataFrame()

        price_val = float(p.iloc[-1]["close"]) if not p.empty else None
        change_pct = None
        if len(p) > 1 and pd.notna(p.iloc[-2]["close"]) and p.iloc[-2]["close"] != 0:
            change_pct = (p.iloc[-1]["close"] / p.iloc[-2]["close"] - 1) * 100

        rsi_val = float(s.iloc[-1]["rsi_14"]) if not s.empty and pd.notna(s.iloc[-1]["rsi_14"]) else None
        sent_val = float(s.iloc[-1]["avg_sentiment"]) if not s.empty and pd.notna(s.iloc[-1]["avg_sentiment"]) else None
        sig_val = s.iloc[-1]["signal"] if not s.empty else None

        rows.append(
            {
                "Mã": sym,
                "Giá (USD)": fmt_price(price_val) if price_val is not None else "—",
                "Thay đổi 1p (%)": round(change_pct, 3) if change_pct is not None else None,
                "RSI-14": round(rsi_val, 1) if rsi_val is not None else None,
                "Cảm xúc 6h": round(sent_val, 3) if sent_val is not None else None,
                "Tín hiệu": SIGNAL_BADGE.get(sig_val, "—") if sig_val else "—",
            }
        )
    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------
# Giao diện Streamlit
# ----------------------------------------------------------------------------
st.set_page_config(page_title="Crypto + Cảm xúc tin tức", layout="wide")
st.title("Giá crypto gần thời gian thực và cảm xúc tin tức")
st.caption(
    "Nguồn: Alpaca API → Redpanda → Apache Flink (SMA-20, RSI-14, chặn rủi ro theo cảm xúc "
    "FinBERT). Giờ hiển thị: Việt Nam (UTC+7)."
)

with st.sidebar:
    st.header("Tùy chọn")
    symbol = st.selectbox("Mã crypto", SYMBOLS)
    auto = st.checkbox("Tự làm mới", value=True)
    interval = st.slider("Chu kỳ làm mới (giây)", 5, 60, 15)
    max_bars = st.slider("Số nến hiển thị gần nhất", 30, 300, 120, step=10)
    if st.button("Làm mới ngay", width="stretch"):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption(f"Redpanda: `{BOOTSTRAP}`")
    st.caption(f"Topics: `{PRICES_TOPIC}`, `{NEWS_TOPIC}`, `{SIGNALS_TOPIC}`")

prices, news, signals, errors = load_all()

for topic, msg in errors.items():
    st.error(f"Không đọc được topic '{topic}': {msg}")
if prices.empty and not errors:
    st.warning(
        f"Chưa có dữ liệu trong `{PRICES_TOPIC}`. Hãy chắc chắn Docker đang chạy và bật `price_producer.py`."
    )

# --- Khối 1: Tổng quan 5 mã crypto ---
if not prices.empty or not signals.empty:
    with st.expander("Tổng quan 5 mã crypto", expanded=True):
        st.dataframe(
            build_overview_table(prices, signals),
            hide_index=True,
            width="stretch",
            column_config={
                "Thay đổi 1p (%)": st.column_config.NumberColumn(format="%+.3f%%"),
                "RSI-14": st.column_config.NumberColumn(format="%.1f"),
                "Cảm xúc 6h": st.column_config.NumberColumn(format="%+.3f"),
            },
        )

# --- Khối 2: Thẻ KPI nhanh cho mã đang chọn ---
p_sym = prices[prices["symbol"] == symbol].tail(max_bars) if not prices.empty else pd.DataFrame()
s_sym = signals[signals["symbol"] == symbol] if not signals.empty else pd.DataFrame()
if not p_sym.empty and not s_sym.empty:
    s_chart = s_sym[s_sym["time"] >= p_sym["time"].min()]
else:
    s_chart = s_sym
n_sym = news[news["symbol"] == symbol] if not news.empty else pd.DataFrame()

c1, c2, c3, c4 = st.columns(4)
if not p_sym.empty:
    last = p_sym.iloc[-1]
    delta = None
    if len(p_sym) > 1 and pd.notna(p_sym.iloc[-2]["close"]) and p_sym.iloc[-2]["close"] != 0:
        delta = f"{(last['close'] / p_sym.iloc[-2]['close'] - 1) * 100:+.3f}%"
    c1.metric(f"Giá mới nhất ({symbol})", f"${fmt_price(last['close'])}", delta)
else:
    c1.metric(f"Giá mới nhất ({symbol})", "—")

if not s_sym.empty:
    ls = s_sym.iloc[-1]
    rsi_txt = f"{ls['rsi_14']:.1f}" if pd.notna(ls["rsi_14"]) else "—"
    sent_txt = f"{ls['avg_sentiment']:+.3f}" if pd.notna(ls["avg_sentiment"]) else "—"
    sig_txt = ls["signal"]
    c2.metric("RSI-14", rsi_txt)
    c3.metric("Cảm xúc TB 6 giờ", sent_txt)
    c4.markdown(
        f"**Tín hiệu hiện tại**<br>"
        f"<span style='font-size:2rem;font-weight:700;color:{SIGNAL_COLOR.get(sig_txt, '#9e9e9e')}'>"
        f"{sig_txt}</span>",
        unsafe_allow_html=True,
    )
else:
    c2.metric("RSI-14", "—")
    c3.metric("Cảm xúc TB 6 giờ", "—")
    c4.metric("Tín hiệu hiện tại", "—")

# --- Khối 3: Biểu đồ giá + SMA-20 + RSI-14 ---
st.subheader(f"Biểu đồ giá {symbol}")
if p_sym.empty:
    st.info("Chưa có nến 1 phút cho mã này.")
else:
    st.plotly_chart(price_chart(p_sym, s_chart), width="stretch")

# --- Khối 4: Cảm xúc tin tức (FinBERT) ---
st.subheader(f"Cảm xúc tin tức {symbol}")
if not n_sym.empty:
    lbl_counts = n_sym["sentiment_label"].value_counts()
    m1, m2, m3 = st.columns(3)
    m1.metric("Tích cực (POSITIVE)", int(lbl_counts.get("POSITIVE", 0)))
    m2.metric("Trung tính (NEUTRAL)", int(lbl_counts.get("NEUTRAL", 0)))
    m3.metric("Tiêu cực (NEGATIVE)", int(lbl_counts.get("NEGATIVE", 0)))

left, right = st.columns([3, 2])
with left:
    if n_sym.empty and s_sym.empty:
        st.info("Chưa có tin tức hoặc điểm cảm xúc cho mã này.")
    else:
        st.plotly_chart(sentiment_chart(n_sym, s_sym), width="stretch")
with right:
    if n_sym.empty:
        st.info("Chưa có tin nào cho mã này. Producer tin tức poll 30 giây một lần.")
    else:
        view = n_sym.sort_values("time", ascending=False).head(15).copy()
        view["Giờ"] = view["time"].dt.strftime("%d/%m %H:%M")
        view["Nhãn"] = view["sentiment_label"].map(lambda x: LABEL_BADGE.get(x, x))
        view = view.rename(columns={"headline": "Tiêu đề", "sentiment_score": "Điểm"})
        st.dataframe(
            view[["Giờ", "Tiêu đề", "Nhãn", "Điểm"]],
            hide_index=True,
            width="stretch",
            height=340,
            column_config={"Điểm": st.column_config.NumberColumn(format="%+.4f")},
        )

# --- Khối 5: Tín hiệu giao dịch (Flink) ---
st.subheader("Tín hiệu giao dịch (Flink)")
if signals.empty:
    st.info(
        f"Chưa có tín hiệu trong `{SIGNALS_TOPIC}`. Hãy kiểm tra Flink Web UI (http://localhost:8081) "
        "và đảm bảo đã có đủ nến để tính SMA-20 / RSI-14."
    )
else:
    counts = signals["signal"].value_counts()
    k1, k2, k3 = st.columns(3)
    k1.metric("BUY", int(counts.get("BUY", 0)))
    k2.metric("SELL", int(counts.get("SELL", 0)))
    k3.metric("HOLD", int(counts.get("HOLD", 0)))

    tbl = signals.sort_values("time", ascending=False).head(20).copy()
    tbl["Giờ"] = tbl["time"].dt.strftime("%d/%m %H:%M")
    tbl["Tín hiệu"] = tbl["signal"].map(lambda x: SIGNAL_BADGE.get(x, x))
    tbl = tbl.rename(
        columns={
            "symbol": "Mã",
            "close_price": "Giá đóng",
            "sma_20": "SMA-20",
            "rsi_14": "RSI-14",
            "avg_sentiment": "Cảm xúc",
        }
    )
    st.dataframe(
        tbl[["Giờ", "Mã", "Giá đóng", "SMA-20", "RSI-14", "Cảm xúc", "Tín hiệu"]],
        hide_index=True,
        width="stretch",
        column_config={
            "Giá đóng": st.column_config.NumberColumn(format="%.4f"),
            "SMA-20": st.column_config.NumberColumn(format="%.4f"),
            "RSI-14": st.column_config.NumberColumn(format="%.2f"),
            "Cảm xúc": st.column_config.NumberColumn(format="%+.4f"),
        },
    )

st.caption(
    f"Cập nhật lúc {pd.Timestamp.now(tz=LOCAL_TZ):%H:%M:%S} · "
    f"{len(prices)} nến, {len(news)} tin, {len(signals)} tín hiệu đã đọc."
)

if auto:
    time.sleep(interval)
    st.cache_data.clear()
    st.rerun()
