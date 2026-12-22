from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import time

from alpaca.common.enums import Sort
from alpaca.data.historical.crypto import CryptoHistoricalDataClient
from alpaca.data.requests import CryptoBarsRequest
from alpaca.data.timeframe import TimeFrame
from confluent_kafka import Producer
from dotenv import load_dotenv

# --- 1. Cấu hình đường dẫn & biến môi trường ---
BASE_DIR = Path(__file__).resolve().parent.parent  # .../part3
ENV_PATH = BASE_DIR / "config" / ".env"

load_dotenv(ENV_PATH)

CRYPTO_SYMBOLS = [s.strip() for s in os.getenv("SYMBOLS", "").split(",") if s.strip()]
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
PRICES_TOPIC = os.getenv("PRICES_TOPIC", "crypto-prices")
POLL_INTERVAL_SECONDS = int(os.getenv("PRICES_POLL_INTERVAL", "15"))
WARMUP_BARS_PER_SYMBOL = 60
MAX_SEEN_KEYS = 5000


# --- 2. Khởi tạo Kafka/Redpanda Producer (confluent-kafka) ---
def create_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "linger.ms": 50,
            "compression.type": "lz4",
        }
    )


def on_delivery(err, msg):
    if err is not None:
        print(f"[Kafka ERROR] Gửi giá thất bại: {err}")


# --- 3. Lấy dữ liệu nến giá Crypto từ Alpaca (không tạo DataFrame để nhẹ RAM) ---
def fetch_price_bars(
    client: CryptoHistoricalDataClient,
    symbols: list[str],
    start: datetime,
    end: datetime,
    limit_per_symbol: int = 100,
) -> list[dict]:
    records: list[dict] = []
    # Gọi từng mã để `limit` áp riêng cho từng symbol (tránh 1 mã chiếm hết limit chung)
    for sym in symbols:
        request_params = CryptoBarsRequest(
            symbol_or_symbols=sym,
            timeframe=TimeFrame.Minute,
            start=start,
            end=end,
            limit=limit_per_symbol,
            sort=Sort.DESC,
        )
        response = client.get_crypto_bars(request_params)
        bars = response.data.get(sym, []) if response and response.data else []

        # Đảo lại từ cũ -> mới để đẩy vào stream theo đúng thứ tự thời gian
        for bar in sorted(bars, key=lambda b: b.timestamp):
            ts_ms = int(bar.timestamp.timestamp() * 1000)
            records.append(
                {
                    "symbol": bar.symbol or sym,
                    "ts": ts_ms,
                    "open": float(bar.open),
                    "high": float(bar.high),
                    "low": float(bar.low),
                    "close": float(bar.close),
                    "volume": float(bar.volume),
                    "source": "alpaca",
                }
            )

    records.sort(key=lambda r: (r["ts"], r["symbol"]))
    return records


def publish_price_records(
    producer: Producer,
    topic: str,
    records: list[dict],
    seen_set: set[tuple[str, int]],
    seen_order: deque[tuple[str, int]],
) -> int:
    sent = 0
    for record in records:
        dedup_key = (record["symbol"], record["ts"])
        if dedup_key in seen_set:
            continue

        producer.produce(
            topic=topic,
            key=record["symbol"].encode("utf-8"),
            value=json.dumps(record).encode("utf-8"),
            timestamp=record["ts"],
            callback=on_delivery,
        )
        producer.poll(0)

        seen_set.add(dedup_key)
        seen_order.append(dedup_key)
        if len(seen_order) > MAX_SEEN_KEYS:
            seen_set.discard(seen_order.popleft())

        sent += 1

    if sent > 0:
        producer.flush(timeout=5)
        print(f"[SENT] {sent} nến 1 phút mới -> topic '{topic}'")
    return sent


def stream_prices():
    # CryptoHistoricalDataClient không cần API key vẫn lấy được dữ liệu crypto của Alpaca
    client = CryptoHistoricalDataClient()
    producer = create_producer(BOOTSTRAP_SERVERS)

    seen_set: set[tuple[str, int]] = set()
    seen_order: deque[tuple[str, int]] = deque()
    warmed_up = False

    print(
        f"Bắt đầu stream giá {CRYPTO_SYMBOLS} -> topic '{PRICES_TOPIC}' "
        f"({BOOTSTRAP_SERVERS}), chu kỳ {POLL_INTERVAL_SECONDS}s..."
    )

    try:
        while True:
            now = datetime.now(timezone.utc)
            try:
                if not warmed_up:
                    # Lần đầu lấy 60 nến gần nhất mỗi mã để Flink tính được MA20/MA50 ngay
                    start = now - timedelta(days=2)
                    records = fetch_price_bars(
                        client, CRYPTO_SYMBOLS, start, now, limit_per_symbol=WARMUP_BARS_PER_SYMBOL
                    )
                    sent = publish_price_records(producer, PRICES_TOPIC, records, seen_set, seen_order)
                    if sent > 0:
                        warmed_up = True
                else:
                    # Các vòng sau chỉ hỏi 5 phút gần nhất, tự khử trùng theo (symbol, timestamp)
                    start = now - timedelta(minutes=5)
                    records = fetch_price_bars(client, CRYPTO_SYMBOLS, start, now, limit_per_symbol=10)
                    sent = publish_price_records(producer, PRICES_TOPIC, records, seen_set, seen_order)
                    if sent == 0:
                        print("[INFO] Chưa có nến 1 phút mới.")
            except Exception as exc:
                print(f"[WARN] Lấy/gửi giá thất bại: {type(exc).__name__}: {exc}")

            time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nĐang dừng price producer...")
    finally:
        producer.flush(timeout=5)
        print("Đã đóng price producer an toàn.")


if __name__ == "__main__":
    stream_prices()
