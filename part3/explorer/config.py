"""Configuration and formatting helpers for Crypto Market Explorer."""
from datetime import timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import math
import os

from dotenv import load_dotenv

PART3_DIR = Path(__file__).resolve().parent.parent
load_dotenv(PART3_DIR / "config" / ".env")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
PRICES_TOPIC = os.getenv("PRICES_TOPIC", "crypto-prices")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "market-metrics-1m")
FLINK_UI_URL = os.getenv("FLINK_UI_URL", "http://localhost:8081").rstrip("/")
EXPECTED_FLINK_JOB = os.getenv("FLINK_JOB_NAME", "crypto-market-explorer-1m")

DEFAULT_SYMBOLS = ["BTC/USD", "ETH/USD", "SOL/USD", "DOGE/USD", "XRP/USD"]
SYMBOLS = [
    s.strip() for s in os.getenv("SYMBOLS", ",".join(DEFAULT_SYMBOLS)).split(",") if s.strip()
] or list(DEFAULT_SYMBOLS)

try:
    LOCAL_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
except ZoneInfoNotFoundError:  # Windows chưa cài tzdata
    LOCAL_TZ = timezone(timedelta(hours=7))

# Khoảng thời gian phân tích. Tất cả đều dựng từ nến 1 phút thật của pipeline.
TIMEFRAME_OPTIONS: dict[str, int | None] = {
    "15 phút gần nhất": 15,
    "30 phút gần nhất": 30,
    "1 giờ gần nhất": 60,
    "2 giờ gần nhất": 120,
    "Toàn bộ dữ liệu đã đọc": None,
}

PALETTE = {
    "bg": "#F5F8FA",
    "card": "#FFFFFF",
    "navy": "#123B36",
    "teal": "#3E8E7E",
    "accent": "#A9CDB8",
    "border": "#E4EEEA",
    "text": "#172B36",
    "muted": "#718096",
    "up": "#16A36A",
    "down": "#DC5555",
    "warning": "#D69E36",
}

COLORS = {
    "up": PALETTE["up"],
    "down": PALETTE["down"],
    "sma": PALETTE["navy"],
    "rsi": PALETTE["teal"],
    "line": PALETTE["teal"],
    "anomaly": PALETTE["warning"],
    "grid": "#E4EEEA",
    "text": PALETTE["text"],
    "muted": PALETTE["muted"],
    "card": PALETTE["card"],
}
SYMBOL_COLORS = {
    "BTC/USD": "#123B36",
    "ETH/USD": "#3E8E7E",
    "SOL/USD": "#16A36A",
    "DOGE/USD": "#D69E36",
    "XRP/USD": "#4A6FA5",
}

STALE_DATA_SECONDS = int(os.getenv("STALE_DATA_SECONDS", "240"))
GAP_TOLERANCE_MIN = 3.0       # khoảng trống > 3 phút được xem là gián đoạn dữ liệu
MIN_ANOMALY_HISTORY = 20      # số nến tối thiểu để có baseline thống kê


def _is_missing(value) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def fmt_price(value) -> str:
    if _is_missing(value):
        return "—"
    v = float(value)
    if abs(v) >= 100:
        return f"${v:,.2f}"
    if abs(v) >= 1:
        return f"${v:,.4f}"
    return f"${v:,.5f}"


def fmt_pct(value, signed: bool = True) -> str:
    if _is_missing(value):
        return "—"
    return f"{float(value):+.2f}%" if signed else f"{float(value):.2f}%"


def fmt_usd(value) -> str:
    if _is_missing(value):
        return "—"
    v = float(value)
    if abs(v) >= 1_000_000:
        return f"${v / 1_000_000:,.2f}M"
    if abs(v) >= 1_000:
        return f"${v / 1_000:,.2f}K"
    return f"${v:,.2f}"


def fmt_duration_s(seconds) -> str:
    if _is_missing(seconds):
        return "—"
    s = max(0, int(round(float(seconds))))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}p {s % 60}s"
    return f"{s // 3600}g {(s % 3600) // 60}p"
