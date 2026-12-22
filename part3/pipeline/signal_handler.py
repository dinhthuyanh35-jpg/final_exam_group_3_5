from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import csv
import json
import os
import time

from alpaca.trading.client import TradingClient
from alpaca.trading.enums import OrderSide, TimeInForce
from alpaca.trading.requests import MarketOrderRequest
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

# --- 1. Cấu hình đường dẫn & biến môi trường ---
BASE_DIR = Path(__file__).resolve().parent.parent  # .../part3
ENV_PATH = BASE_DIR / "config" / ".env"
LOG_DIR = BASE_DIR / "logs"
LOG_FILE = LOG_DIR / "trade_signals.csv"

load_dotenv(ENV_PATH)

API_KEY = os.getenv("ALPACA_API_KEY")
SECRET_KEY = os.getenv("ALPACA_SECRET_KEY")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
SIGNALS_TOPIC = os.getenv("SIGNALS_TOPIC", "trading-signals")
CONSUMER_GROUP = os.getenv("SIGNAL_CONSUMER_GROUP", "signal-handler-group")

# --- 2. Tham số Quản trị Rủi ro (Lớp 1 + Lớp 2 + Lớp 4 cho Crypto) ---
DRY_RUN = os.getenv("DRY_RUN", "false").lower() == "true"

# Lớp 1: Chống giật lệnh (Cooldown & lọc tín hiệu cũ)
COOLDOWN_SECONDS = int(os.getenv("TRADE_COOLDOWN_SECONDS", "300"))
MAX_SIGNAL_AGE_SECONDS = int(os.getenv("MAX_SIGNAL_AGE_SECONDS", "300"))

# Lớp 2: Định cỡ vị thế theo rủi ro (Risk-Based Position Sizing)
RISK_PER_TRADE_PCT = float(os.getenv("RISK_PER_TRADE_PCT", "0.002"))  # 0.2% Equity mỗi lệnh
MAX_POSITION_PCT = float(os.getenv("MAX_POSITION_PCT", "0.10"))       # Trần 10% Equity/mã
MIN_ORDER_NOTIONAL_USD = 10.0                                         # Tối thiểu $10 trên Alpaca

# Ngưỡng Hard Stop-Loss theo độ biến động từng đồng crypto
SYMBOL_STOP_LOSS_PCT: dict[str, float] = {
    "BTC/USD": 0.02,   # 2%
    "ETH/USD": 0.02,   # 2%
    "SOL/USD": 0.03,   # 3%
    "XRP/USD": 0.03,   # 3%
    "DOGE/USD": 0.04,  # 4%
}
DEFAULT_STOP_LOSS_PCT = 0.03

# Lớp 4: Quản trị thoát lệnh chủ động (Active Exit Management)
TRAILING_ACTIVATION_PCT = float(os.getenv("TRAILING_ACTIVATION_PCT", "0.015"))  # Kích hoạt khi lãi >= 1.5%
TRAILING_DROP_PCT = float(os.getenv("TRAILING_DROP_PCT", "0.010"))              # Chốt khi tụt >= 1.0% từ đỉnh
EVENT_STOP_SENTIMENT = float(os.getenv("EVENT_STOP_SENTIMENT", "-0.50"))        # Thoát khẩn cấp khi tin cực xấu

ACCOUNT_SYNC_INTERVAL_SECONDS = 30.0


@dataclass
class PositionState:
    symbol: str          # Dạng chuẩn Alpaca position: 'BTCUSD'
    entry_price: float
    peak_price: float


def normalize_symbol(symbol: str) -> str:
    """Alpaca Trading positions dùng 'BTCUSD', trong khi market data dùng 'BTC/USD'."""
    return symbol.replace("/", "").upper().strip()


class PortfolioManager:
    """Cache vốn (Equity) và vị thế đang mở (entry_price, peak_price) trong RAM."""

    def __init__(self, trading_client: TradingClient):
        self.client = trading_client
        self.positions: dict[str, PositionState] = {}
        self.last_trade_ts: dict[str, float] = {}
        self.equity: float = 100_000.0
        self._last_sync: float = 0.0

    def sync(self, force: bool = False):
        now = time.time()
        if not force and (now - self._last_sync) < ACCOUNT_SYNC_INTERVAL_SECONDS:
            return

        account = self.client.get_account()
        self.equity = float(account.equity)

        raw_positions = self.client.get_all_positions()
        fresh: dict[str, PositionState] = {}
        for pos in raw_positions:
            norm_sym = normalize_symbol(pos.symbol)
            entry = float(pos.avg_entry_price)
            curr = float(pos.current_price)
            prev_peak = self.positions[norm_sym].peak_price if norm_sym in self.positions else entry
            fresh[norm_sym] = PositionState(
                symbol=norm_sym,
                entry_price=entry,
                peak_price=max(prev_peak, entry, curr),
            )

        self.positions = fresh
        self._last_sync = now


# --- 3. Lớp 2: Tính khối lượng vị thế theo rủi ro & cảm xúc ---
def sentiment_multiplier(avg_sentiment: float) -> float:
    """Co giãn khối lượng trong [0.60, 1.25] theo điểm cảm xúc FinBERT."""
    return max(0.60, min(1.25, 1.0 + 0.35 * avg_sentiment))


def compute_risk_based_notional(symbol: str, equity: float, avg_sentiment: float) -> tuple[float, float]:
    sl_pct = SYMBOL_STOP_LOSS_PCT.get(symbol, DEFAULT_STOP_LOSS_PCT)
    raw_notional = (equity * RISK_PER_TRADE_PCT / sl_pct) * sentiment_multiplier(avg_sentiment)
    notional = min(raw_notional, equity * MAX_POSITION_PCT)
    return round(notional, 2), sl_pct


# --- 4. Tiện ích thời gian & ghi log CSV ---
def parse_signal_time(raw_time: str | None) -> datetime | None:
    if not raw_time:
        return None
    try:
        dt = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def append_csv_log(payload: dict, action: str, note: str):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    file_exists = LOG_FILE.exists()
    fieldnames = [
        "logged_at",
        "symbol",
        "signal_time",
        "close_price",
        "sma_20",
        "rsi_14",
        "avg_sentiment",
        "signal",
        "action",
        "note",
    ]
    with open(LOG_FILE, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(
            {
                "logged_at": datetime.now(timezone.utc).isoformat(),
                "symbol": payload.get("symbol"),
                "signal_time": payload.get("signal_time"),
                "close_price": payload.get("close_price"),
                "sma_20": payload.get("sma_20"),
                "rsi_14": payload.get("rsi_14"),
                "avg_sentiment": payload.get("avg_sentiment"),
                "signal": payload.get("signal"),
                "action": action,
                "note": note,
            }
        )


# --- 5. Lớp 4: Kiểm tra thoát lệnh chủ động (chạy trên MỌI bản ghi kể cả HOLD) ---
def close_open_position(
    pm: PortfolioManager,
    symbol: str,
    payload: dict,
    action_label: str,
    reason: str,
):
    norm_sym = normalize_symbol(symbol)
    now_ts = time.time()

    if DRY_RUN:
        note = f"DRY_RUN {reason}"
        print(f"[DRY_RUN:{action_label}] {symbol} | {note}")
        append_csv_log(payload, f"DRY_RUN_{action_label}", note)
        pm.positions.pop(norm_sym, None)
        pm.last_trade_ts[symbol] = now_ts
        return

    order = pm.client.close_position(norm_sym)
    pm.positions.pop(norm_sym, None)
    pm.last_trade_ts[symbol] = now_ts
    note = f"{reason} | close_order_id={order.id}"
    print(f"[{action_label}] {symbol} | {note}")
    append_csv_log(payload, action_label, note)
    pm.sync(force=True)


def check_active_exit_rules(
    pm: PortfolioManager,
    symbol: str,
    close_price: float,
    avg_sentiment: float,
    payload: dict,
) -> bool:
    pos = pm.positions.get(normalize_symbol(symbol))
    if pos is None or close_price <= 0:
        return False

    if close_price > pos.peak_price:
        pos.peak_price = close_price

    pnl_pct = (close_price - pos.entry_price) / pos.entry_price
    sl_pct = SYMBOL_STOP_LOSS_PCT.get(symbol, DEFAULT_STOP_LOSS_PCT)

    # 1. Hard Stop-Loss
    if pnl_pct <= -sl_pct:
        close_open_position(
            pm,
            symbol,
            payload,
            "EXIT_STOP_LOSS",
            f"Hard SL chạm ngưỡng ({pnl_pct*100:.2f}% <= -{sl_pct*100:.2f}%)",
        )
        return True

    # 2. Event Stop (tin sốc cực đoan từ FinBERT)
    if avg_sentiment <= EVENT_STOP_SENTIMENT:
        close_open_position(
            pm,
            symbol,
            payload,
            "EXIT_EVENT_STOP",
            f"Tin sốc cực đoan (sent={avg_sentiment:+.4f} <= {EVENT_STOP_SENTIMENT:+.2f})",
        )
        return True

    # 3. Trailing Stop (chốt lời trượt theo đỉnh)
    peak_gain_pct = (pos.peak_price - pos.entry_price) / pos.entry_price
    drop_from_peak = (pos.peak_price - close_price) / pos.peak_price
    if peak_gain_pct >= TRAILING_ACTIVATION_PCT and drop_from_peak >= TRAILING_DROP_PCT:
        close_open_position(
            pm,
            symbol,
            payload,
            "EXIT_TRAILING_STOP",
            f"Trailing Stop (đỉnh +{peak_gain_pct*100:.2f}%, tụt -{drop_from_peak*100:.2f}%)",
        )
        return True

    return False


# --- 6. Xử lý tín hiệu chính ---
def handle_signal(pm: PortfolioManager, payload: dict):
    symbol = (payload.get("symbol") or "").strip().upper()
    signal = (payload.get("signal") or "HOLD").upper()
    close_price = float(payload.get("close_price") or 0.0)
    sma_20 = float(payload.get("sma_20") or 0.0)
    rsi_14 = float(payload.get("rsi_14") or 50.0)
    avg_sentiment = float(payload.get("avg_sentiment") or 0.0)

    if not symbol or close_price <= 0:
        return

    pm.sync(force=False)

    # Luôn kiểm tra Lớp 4 (Hard SL / Event Stop / Trailing Stop) trước — kể cả khi signal == HOLD
    if check_active_exit_rules(pm, symbol, close_price, avg_sentiment, payload):
        return

    if signal == "HOLD":
        print(
            f"[HOLD] {symbol} | price={close_price} | sma20={sma_20} | "
            f"rsi14={rsi_14} | sent={avg_sentiment:+.4f}"
        )
        return

    # Lớp 1a: Lọc tín hiệu quá cũ (tránh vào lệnh theo nến warm-up)
    sig_dt = parse_signal_time(payload.get("signal_time"))
    if sig_dt is not None:
        age = (datetime.now(timezone.utc) - sig_dt).total_seconds()
        if age > MAX_SIGNAL_AGE_SECONDS:
            note = f"Bỏ qua tín hiệu cũ ({int(age)}s > {MAX_SIGNAL_AGE_SECONDS}s)"
            print(f"[SKIP] {symbol} {signal} | {note}")
            append_csv_log(payload, "SKIP_STALE", note)
            return

    # Lớp 1b: Cooldown chống spam lệnh
    now_ts = time.time()
    elapsed = now_ts - pm.last_trade_ts.get(symbol, 0.0)
    if elapsed < COOLDOWN_SECONDS:
        note = f"Đang trong cooldown ({int(COOLDOWN_SECONDS - elapsed)}s còn lại)"
        print(f"[SKIP] {symbol} {signal} | {note}")
        append_csv_log(payload, "SKIP_COOLDOWN", note)
        return

    norm_sym = normalize_symbol(symbol)
    has_position = norm_sym in pm.positions

    if signal == "BUY":
        if has_position:
            note = "Đã có vị thế mở, không mua đúp"
            print(f"[SKIP] {symbol} BUY | {note}")
            append_csv_log(payload, "SKIP_HAS_POSITION", note)
            return

        # Lớp 2: Định cỡ vị thế theo rủi ro & cảm xúc
        notional, sl_pct = compute_risk_based_notional(symbol, pm.equity, avg_sentiment)
        if notional < MIN_ORDER_NOTIONAL_USD:
            note = f"Notional (${notional}) nhỏ hơn mức tối thiểu ${MIN_ORDER_NOTIONAL_USD}"
            print(f"[SKIP] {symbol} BUY | {note}")
            append_csv_log(payload, "SKIP_SMALL_SIZE", note)
            return

        if DRY_RUN:
            note = f"DRY_RUN BUY notional=${notional} (SL={sl_pct*100:.0f}%, sent={avg_sentiment:+.4f})"
            print(f"[DRY_RUN:BUY] {symbol} | {note}")
            append_csv_log(payload, "DRY_RUN_BUY", note)
            pm.positions[norm_sym] = PositionState(norm_sym, close_price, close_price)
            pm.last_trade_ts[symbol] = now_ts
            return

        # Crypto trên Alpaca dùng TimeInForce.GTC (không hỗ trợ DAY)
        order_data = MarketOrderRequest(
            symbol=symbol,
            notional=notional,
            side=OrderSide.BUY,
            time_in_force=TimeInForce.GTC,
        )
        order = pm.client.submit_order(order_data=order_data)
        pm.positions[norm_sym] = PositionState(norm_sym, close_price, close_price)
        pm.last_trade_ts[symbol] = now_ts
        note = f"order_id={order.id}, notional=${notional}, SL={sl_pct*100:.0f}%"
        print(f"[ORDER BUY] {symbol} | {note}")
        append_csv_log(payload, "BUY_SUBMITTED", note)
        pm.sync(force=True)

    elif signal == "SELL":
        if not has_position:
            note = "Chưa có vị thế để bán"
            print(f"[SKIP] {symbol} SELL | {note}")
            append_csv_log(payload, "SKIP_NO_POSITION", note)
            return

        close_open_position(pm, symbol, payload, "SELL_SUBMITTED", "Tín hiệu SELL từ Flink")


def create_consumer(bootstrap_servers: str, group_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )


def run_signal_handler():
    if not API_KEY or not SECRET_KEY:
        raise ValueError("Thiếu ALPACA_API_KEY hoặc ALPACA_SECRET_KEY trong part3/config/.env")

    trading_client = TradingClient(API_KEY, SECRET_KEY, paper=True)
    pm = PortfolioManager(trading_client)
    pm.sync(force=True)

    consumer = create_consumer(BOOTSTRAP_SERVERS, CONSUMER_GROUP)
    consumer.subscribe([SIGNALS_TOPIC])

    mode = "DRY_RUN" if DRY_RUN else "PAPER_TRADING"
    print(
        f"Bắt đầu lắng nghe '{SIGNALS_TOPIC}' ({BOOTSTRAP_SERVERS}) | mode={mode} | "
        f"equity=${pm.equity:,.2f} | open_positions={list(pm.positions.keys())} | "
        f"cooldown={COOLDOWN_SECONDS}s"
    )

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[Kafka ERROR] {msg.error()}")
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
                handle_signal(pm, payload)
            except Exception as exc:
                print(f"[WARN] Lỗi xử lý tín hiệu: {type(exc).__name__}: {exc}")

    except KeyboardInterrupt:
        print("\nĐang dừng signal handler...")
    finally:
        consumer.close()
        print("Đã đóng signal handler an toàn.")


if __name__ == "__main__":
    run_signal_handler()
