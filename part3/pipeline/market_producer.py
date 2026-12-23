from collections import deque
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import re
import time

import numpy as np
import onnxruntime as ort
from alpaca.data.historical.news import NewsClient
from alpaca.data.requests import NewsRequest
from confluent_kafka import Producer
from dotenv import load_dotenv
from transformers import AutoTokenizer

# --- 1. Cấu hình đường dẫn & biến môi trường ---
BASE_DIR = Path(__file__).resolve().parent.parent  # .../part3
ENV_PATH = BASE_DIR / "config" / ".env"
MODEL_DIR = BASE_DIR / "models" / "finbert_int8"

load_dotenv(ENV_PATH)

API_KEY = os.getenv("ALPACA_API_KEY")
SECRET_KEY = os.getenv("ALPACA_SECRET_KEY")
RAW_SYMBOLS = [s.strip() for s in os.getenv("SYMBOLS", "").split(",") if s.strip()] or ["BTC/USD"]
# Map mã gốc từ News API ("BTC") -> mã chuẩn của Flink crypto_prices ("BTC/USD")
BASE_TO_PAIR = {s.split("/")[0].upper(): s for s in RAW_SYMBOLS}
NEWS_SYMBOLS = ",".join(BASE_TO_PAIR.keys())

# Alpaca gắn symbol theo mã chứng khoán, nên BTC/SOL có thể trỏ tới doanh nghiệp
# không liên quan crypto. Chỉ nhận bài có tên tài sản rõ ràng, hoặc ticker đi kèm
# ngữ cảnh crypto trong headline/summary.
ASSET_NAME_PATTERNS = {
    "BTC": re.compile(r"\bbitcoin\b", re.IGNORECASE),
    "ETH": re.compile(r"\b(?:ethereum|ether)\b", re.IGNORECASE),
    "SOL": re.compile(r"\bsolana\b", re.IGNORECASE),
    "DOGE": re.compile(r"\bdogecoin\b", re.IGNORECASE),
    "XRP": re.compile(r"\bripple\b", re.IGNORECASE),
}
CRYPTO_CONTEXT_PATTERN = re.compile(
    r"\b(?:crypto(?:currency)?|blockchain|token|coin|wallet|exchange|"
    r"on[- ]chain|digital currency|mining|defi)\b",
    re.IGNORECASE,
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
NEWS_TOPIC = os.getenv("NEWS_TOPIC", "market-news")
POLL_INTERVAL_SECONDS = int(os.getenv("NEWS_POLL_INTERVAL", "30"))
MAX_SEEN_IDS = 2000


# --- 2. Nạp model FinBERT ONNX INT8 (1 lần duy nhất, giới hạn CPU) ---
def load_sentiment_model(model_dir: Path):
    tokenizer = AutoTokenizer.from_pretrained(str(model_dir))
    with open(model_dir / "config.json", "r", encoding="utf-8") as f:
        id2label = {int(k): v.lower() for k, v in json.load(f)["id2label"].items()}

    sess_opts = ort.SessionOptions()
    sess_opts.intra_op_num_threads = 2
    sess_opts.inter_op_num_threads = 1

    session = ort.InferenceSession(
        str(model_dir / "model_quantized.onnx"),
        sess_options=sess_opts,
        providers=["CPUExecutionProvider"],
    )
    valid_inputs = {inp.name for inp in session.get_inputs()}
    return tokenizer, id2label, session, valid_inputs


tokenizer, id2label, session, valid_inputs = load_sentiment_model(MODEL_DIR)


def analyze_sentiment(text: str) -> dict:
    if not text or not text.strip():
        return {"sentiment_score": 0.0, "sentiment_label": "NEUTRAL"}

    encoded = tokenizer(text, return_tensors="np", truncation=True, max_length=128)
    # Ép kiểu int64 bắt buộc để không lỗi trên Windows
    ort_inputs = {
        k: v.astype(np.int64) for k, v in encoded.items() if k in valid_inputs
    }

    logits = session.run(None, ort_inputs)[0][0]
    exp = np.exp(logits - np.max(logits))
    probs = exp / exp.sum()
    scores = {id2label[i]: float(probs[i]) for i in range(len(probs))}

    compound = round(scores.get("positive", 0.0) - scores.get("negative", 0.0), 4)
    label = max(scores, key=scores.get).upper()
    return {"sentiment_score": compound, "sentiment_label": label}


# --- 3. Khởi tạo Kafka/Redpanda Producer (confluent-kafka) ---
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
        print(f"[Kafka ERROR] Gửi thất bại: {err}")


def is_crypto_relevant(pair_symbol: str, text: str) -> bool:
    """Reject stock/company news whose ticker happens to match a crypto symbol."""
    base_symbol = pair_symbol.split("/")[0].upper()
    if ASSET_NAME_PATTERNS.get(base_symbol, re.compile(r"(?!)")).search(text):
        return True

    ticker_pattern = re.compile(rf"\b{re.escape(base_symbol)}\b", re.IGNORECASE)
    return bool(
        ticker_pattern.search(text) and CRYPTO_CONTEXT_PATTERN.search(text)
    )


# --- 4. Lấy tin tức từ Alpaca (không tạo DataFrame để tiết kiệm RAM) ---
def fetch_news_items(
    client: NewsClient,
    symbols: str,
    start: datetime | None = None,
    limit: int = 10,
) -> list:
    params = NewsRequest(symbols=symbols or None, start=start, limit=limit)
    response = client.get_news(params)
    items = response.data.get("news", []) if response and response.data else []
    # Sắp xếp cũ -> mới để đẩy vào stream theo đúng thứ tự thời gian
    return sorted(items, key=lambda x: x.created_at)


def stream_news():
    if not API_KEY or not SECRET_KEY:
        raise ValueError("Thiếu ALPACA_API_KEY hoặc ALPACA_SECRET_KEY trong part3/config/.env")

    client = NewsClient(api_key=API_KEY, secret_key=SECRET_KEY)
    producer = create_producer(BOOTSTRAP_SERVERS)

    # Dùng set + deque có giới hạn kích thước để lọc trùng mà không phình RAM
    seen_set: set[int] = set()
    seen_order: deque[int] = deque()
    last_created_at: datetime | None = None

    print(
        f"Bắt đầu stream tin tức [{NEWS_SYMBOLS}] -> topic '{NEWS_TOPIC}' "
        f"({BOOTSTRAP_SERVERS}), chu kỳ {POLL_INTERVAL_SECONDS}s..."
    )

    try:
        while True:
            try:
                items = fetch_news_items(
                    client=client,
                    symbols=NEWS_SYMBOLS,
                    start=last_created_at,
                    limit=10,
                )
                sent_count = 0

                for item in items:
                    if item.id in seen_set:
                        continue

                    # Đánh dấu cả tin không liên quan để không xử lý lại ở lần poll sau.
                    seen_set.add(item.id)
                    seen_order.append(item.id)
                    if len(seen_order) > MAX_SEEN_IDS:
                        seen_set.discard(seen_order.popleft())
                    if last_created_at is None or item.created_at > last_created_at:
                        last_created_at = item.created_at

                    article_text = f"{item.headline or ''}. {item.summary or ''}"

                    # Map các mã trong bài báo về định dạng cặp chuẩn (vd: "BTC" -> "BTC/USD")
                    matched_pairs = list(
                        dict.fromkeys(
                            BASE_TO_PAIR[sym.split("/")[0].upper()]
                            for sym in (item.symbols or [])
                            if sym.split("/")[0].upper() in BASE_TO_PAIR
                            and is_crypto_relevant(
                                BASE_TO_PAIR[sym.split("/")[0].upper()], article_text
                            )
                        )
                    )
                    if not matched_pairs:
                        continue

                    text_for_model = (
                        f"{item.headline}. {item.summary}".strip(" .")
                        if item.summary
                        else item.headline
                    )
                    sentiment = analyze_sentiment(text_for_model)
                    ts_ms = int(item.created_at.timestamp() * 1000)

                    for pair_symbol in matched_pairs:
                        payload = {
                            "news_id": str(item.id),
                            "symbol": pair_symbol,
                            "ts": ts_ms,
                            "headline": item.headline,
                            "source": item.source or "alpaca",
                            **sentiment,
                        }

                        producer.produce(
                            topic=NEWS_TOPIC,
                            key=pair_symbol.encode("utf-8"),
                            value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                            timestamp=ts_ms,
                            callback=on_delivery,
                        )
                        producer.poll(0)
                        sent_count += 1
                        print(
                            f"[SENT] id={item.id} | {pair_symbol} | "
                            f"{sentiment['sentiment_label']} ({sentiment['sentiment_score']:+.4f}) "
                            f"| {item.headline[:60]}"
                        )

                if sent_count > 0:
                    producer.flush(timeout=5)
                else:
                    print("[INFO] Chưa có tin mới.")

            except Exception as exc:
                print(f"[WARN] Lỗi khi lấy/gửi tin: {exc}")

            time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nĐang dừng producer...")
    finally:
        producer.flush(timeout=5)
        print("Đã đóng producer an toàn.")


if __name__ == "__main__":
    stream_news()
