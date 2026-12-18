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

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SIGNALS_TOPIC = os.getenv("SIGNALS_TOPIC", "trading_signals")
CONSUMER_GROUP = os.getenv("SIGNAL_CONSUMER_GROUP", "signal-handler-group")

# Cấu hình quản trị rủi ro (có thể ghi đè trong part3/config/.env)
ORDER_NOTIONAL_USD = float(os.getenv("ORDER_NOTIONAL_USD", "1000"))
COOLDOWN_SECONDS = int(os.getenv("TRADE_COOLDOWN_SECONDS", "300"))
MAX_SIGNAL_AGE_SECONDS = int(os.getenv("MAX_SIGNAL_AGE_SECONDS", "300"))
DRY_RUN = os.getenv("DRY_RUN", "false").lower() == "true"


# --- 2. Tiện ích chuẩn hóa & ghi log CSV ---
def normalize_symbol(symbol: str) -> str:
    """Alpaca Trading positions thường dùng 'BTCUSD', trong khi market data dùng 'BTC/USD'."""
    return symbol.replace("/", "").upper().strip()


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


# --- 3. Khởi tạo Kafka Consumer & Alpaca Paper Trading Client ---
def create_consumer(bootstrap_servers: str, group_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )


def get_open_position_symbols(trading_client: TradingClient) -> set[str]:
    positions = trading_client.get_all_positions()
    return {normalize_symbol(pos.symbol) for pos in positions}


def handle_signal(
    trading_client: TradingClient,
    payload: dict,
    last_trade_ts: dict[str, float],
):
    symbol = payload.get("symbol")
    signal = (payload.get("signal") or "HOLD").upper()
    close_price = payload.get("close_price")
    sma_20 = payload.get("sma_20")
    rsi_14 = payload.get("rsi_14")
    avg_sentiment = payload.get("avg_sentiment")

    if not symbol:
        return

    # 1. Bỏ qua tín hiệu HOLD
    if signal == "HOLD":
        print(
            f"[HOLD] {symbol} | price={close_price} | sma20={sma_20} | "
            f"rsi14={rsi_14} | sent={avg_sentiment}"
        )
        return

    # 2. Lọc tín hiệu quá cũ (tránh vào lệnh theo các nến warm-up lịch sử)
    sig_dt = parse_signal_time(payload.get("signal_time"))
    if sig_dt is not None:
        age = (datetime.now(timezone.utc) - sig_dt).total_seconds()
        if age > MAX_SIGNAL_AGE_SECONDS:
            note = f"Bỏ qua tín hiệu cũ ({int(age)}s > {MAX_SIGNAL_AGE_SECONDS}s)"
            print(f"[SKIP] {symbol} {signal} | {note}")
            append_csv_log(payload, "SKIP_STALE", note)
            return

    # 3. Kiểm tra cooldown để tránh spam lệnh cho cùng 1 mã
    now_ts = time.time()
    elapsed = now_ts - last_trade_ts.get(symbol, 0.0)
    if elapsed < COOLDOWN_SECONDS:
        note = f"Đang trong cooldown ({int(COOLDOWN_SECONDS - elapsed)}s còn lại)"
        print(f"[SKIP] {symbol} {signal} | {note}")
        append_csv_log(payload, "SKIP_COOLDOWN", note)
        return

    # 4. Kiểm tra vị thế hiện tại trên Alpaca Paper
    open_positions = get_open_position_symbols(trading_client)
    has_position = normalize_symbol(symbol) in open_positions

    if signal == "BUY":
        if has_position:
            note = "Đã có vị thế mở, không mua đúp"
            print(f"[SKIP] {symbol} BUY | {note}")
            append_csv_log(payload, "SKIP_HAS_POSITION", note)
            return

        if DRY_RUN:
            note = f"DRY_RUN BUY ${ORDER_NOTIONAL_USD}"
            print(f"[DRY_RUN] {symbol} | {note}")
            append_csv_log(payload, "DRY_RUN_BUY", note)
            last_trade_ts[symbol] = now_ts
            return

        # Crypto trên Alpaca dùng TimeInForce.GTC (không hỗ trợ DAY)
        order_data = MarketOrderRequest(
            symbol=symbol,
            notional=ORDER_NOTIONAL_USD,
            side=OrderSide.BUY,
            time_in_force=TimeInForce.GTC,
        )
        order = trading_client.submit_order(order_data=order_data)
        last_trade_ts[symbol] = now_ts
        note = f"order_id={order.id}, notional=${ORDER_NOTIONAL_USD}"
        print(f"[ORDER BUY] {symbol} | {note}")
        append_csv_log(payload, "BUY_SUBMITTED", note)

    elif signal == "SELL":
        if not has_position:
            note = "Chưa có vị thế để bán"
            print(f"[SKIP] {symbol} SELL | {note}")
            append_csv_log(payload, "SKIP_NO_POSITION", note)
            return

        if DRY_RUN:
            note = "DRY_RUN CLOSE POSITION"
            print(f"[DRY_RUN] {symbol} | {note}")
            append_csv_log(payload, "DRY_RUN_SELL", note)
            last_trade_ts[symbol] = now_ts
            return

        order = trading_client.close_position(normalize_symbol(symbol))
        last_trade_ts[symbol] = now_ts
        note = f"close_order_id={order.id}"
        print(f"[ORDER SELL] {symbol} | {note}")
        append_csv_log(payload, "SELL_SUBMITTED", note)


def run_signal_handler():
    if not API_KEY or not SECRET_KEY:
        raise ValueError("Thiếu ALPACA_API_KEY hoặc ALPACA_SECRET_KEY trong part3/config/.env")

    trading_client = TradingClient(API_KEY, SECRET_KEY, paper=True)
    consumer = create_consumer(BOOTSTRAP_SERVERS, CONSUMER_GROUP)
    consumer.subscribe([SIGNALS_TOPIC])

    last_trade_ts: dict[str, float] = {}
    mode = "DRY_RUN" if DRY_RUN else "PAPER_TRADING"
    print(
        f"Bắt đầu lắng nghe topic '{SIGNALS_TOPIC}' ({BOOTSTRAP_SERVERS}) | "
        f"mode={mode} | notional=${ORDER_NOTIONAL_USD} | cooldown={COOLDOWN_SECONDS}s"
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
                handle_signal(trading_client, payload, last_trade_ts)
            except Exception as exc:
                print(f"[WARN] Lỗi xử lý tín hiệu: {type(exc).__name__}: {exc}")

    except KeyboardInterrupt:
        print("\nĐang dừng signal handler...")
    finally:
        consumer.close()
        print("Đã đóng signal handler an toàn.")


if __name__ == "__main__":
    run_signal_handler()
