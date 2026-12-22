from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
import hashlib
import json
import os
import re
import time
import xml.etree.ElementTree as ET

import numpy as np
import onnxruntime as ort
import requests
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
RAW_SYMBOLS = [
    s.strip() for s in os.getenv("SYMBOLS", "").split(",") if s.strip()
] or ["BTC/USD", "ETH/USD", "SOL/USD", "DOGE/USD", "XRP/USD"]

# Map mã gốc ("BTC") -> mã chuẩn của Flink crypto_prices ("BTC/USD")
BASE_TO_PAIR = {s.split("/")[0].upper(): s for s in RAW_SYMBOLS}
NEWS_SYMBOLS = ",".join(BASE_TO_PAIR.keys())

# Nguồn RSS crypto công khai (miễn phí, không cần API key)
RSS_FEEDS: dict[str, str] = {
    "cointelegraph": "https://cointelegraph.com/rss",
    "decrypt": "https://decrypt.co/feed",
}
RSS_HEADERS = {"User-Agent": "Mozilla/5.0"}

# Bộ lọc nhận diện đúng 5 đồng crypto (chống nhầm mã chứng khoán trùng ticker trên Alpaca)
ASSET_NAME_PATTERNS = {
    "BTC": re.compile(r"\bbitcoin\b", re.IGNORECASE),
    "ETH": re.compile(r"\b(?:ethereum|ether)\b", re.IGNORECASE),
    "SOL": re.compile(r"\bsolana\b", re.IGNORECASE),
    "DOGE": re.compile(r"\bdogecoin\b", re.IGNORECASE),
    "XRP": re.compile(r"\b(?:ripple|xrp)\b", re.IGNORECASE),
}
TICKER_PATTERNS = {
    base: re.compile(rf"\b{re.escape(base)}\b", re.IGNORECASE)
    for base in BASE_TO_PAIR
}
CRYPTO_CONTEXT_PATTERN = re.compile(
    r"\b(?:crypto(?:currency)?|blockchain|token|coin|wallet|exchange|"
    r"on[- ]chain|digital currency|mining|defi|etf)\b",
    re.IGNORECASE,
)
HTML_TAG_RE = re.compile(r"<[^>]+>")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
NEWS_TOPIC = os.getenv("NEWS_TOPIC", "market-news")
POLL_INTERVAL_SECONDS = int(os.getenv("NEWS_POLL_INTERVAL", "30"))
MAX_SEEN_IDS = 3000


@dataclass
class NormalizedArticle:
    uid: str            # ID duy nhất nội bộ để khử trùng giữa các nguồn
    raw_id: str         # Phần ID để ghép vào news_id theo Data Contract
    source: str         # "alpaca", "cointelegraph", "decrypt"
    headline: str
    summary: str
    created_at: datetime
    matched_pairs: list[str]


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


def strip_html(text: str) -> str:
    return " ".join(HTML_TAG_RE.sub(" ", text or "").split())


def match_crypto_pairs(text: str, candidate_bases: list[str] | None = None, strict_context: bool = False) -> list[str]:
    """Ánh xạ văn bản tin tức sang danh sách mã chuẩn ('BTC/USD', ...)."""
    bases = candidate_bases if candidate_bases is not None else list(BASE_TO_PAIR.keys())
    matched: list[str] = []

    for base in bases:
        base_u = base.split("/")[0].upper()
        if base_u not in BASE_TO_PAIR:
            continue

        name_hit = bool(ASSET_NAME_PATTERNS.get(base_u, re.compile(r"(?!)")).search(text))
        ticker_hit = bool(TICKER_PATTERNS[base_u].search(text))

        if name_hit:
            matched.append(BASE_TO_PAIR[base_u])
        elif ticker_hit and (not strict_context or CRYPTO_CONTEXT_PATTERN.search(text)):
            matched.append(BASE_TO_PAIR[base_u])

    return list(dict.fromkeys(matched))


# --- 4. Thu thập tin từ 3 nguồn: Alpaca News + Cointelegraph RSS + Decrypt RSS ---
def fetch_alpaca_articles(client: NewsClient | None, start: datetime | None = None, limit: int = 15) -> list[NormalizedArticle]:
    if client is None:
        return []
    params = NewsRequest(symbols=NEWS_SYMBOLS or None, start=start, limit=limit)
    response = client.get_news(params)
    items = response.data.get("news", []) if response and response.data else []

    articles: list[NormalizedArticle] = []
    for item in items:
        headline = (item.headline or "").strip()
        summary = strip_html(item.summary or "")
        if not headline:
            continue

        article_text = f"{headline}. {summary}"
        # Alpaca lẫn mã chứng khoán nên bật strict_context=True
        matched = match_crypto_pairs(article_text, candidate_bases=item.symbols or [], strict_context=True)
        if not matched:
            continue

        source = (item.source or "alpaca").strip().lower()
        articles.append(
            NormalizedArticle(
                uid=f"alpaca:{item.id}",
                raw_id=str(item.id),
                source=source,
                headline=headline,
                summary=summary,
                created_at=item.created_at.astimezone(timezone.utc),
                matched_pairs=matched,
            )
        )
    return articles


def parse_rss_datetime(raw_date: str | None) -> datetime:
    if not raw_date:
        return datetime.now(timezone.utc)
    try:
        dt = parsedate_to_datetime(raw_date.strip())
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return datetime.now(timezone.utc)


def fetch_rss_articles(source_name: str, url: str, timeout: int = 8) -> list[NormalizedArticle]:
    articles: list[NormalizedArticle] = []
    try:
        resp = requests.get(url, headers=RSS_HEADERS, timeout=timeout)
        if resp.status_code != 200:
            print(f"[WARN] RSS {source_name} trả về HTTP {resp.status_code}")
            return []

        root = ET.fromstring(resp.content)
        for node in root.findall(".//item"):
            headline = strip_html(node.findtext("title") or "")
            summary = strip_html(node.findtext("description") or "")
            link = (node.findtext("link") or "").strip()
            guid = (node.findtext("guid") or link or headline).strip()
            pub_dt = parse_rss_datetime(node.findtext("pubDate"))

            if not headline:
                continue

            article_text = f"{headline}. {summary}"
            # Cointelegraph & Decrypt đã là báo chuyên crypto -> không cần strict_context
            matched = match_crypto_pairs(article_text, candidate_bases=None, strict_context=False)
            if not matched:
                continue

            short_hash = hashlib.md5(guid.encode("utf-8")).hexdigest()[:10]
            articles.append(
                NormalizedArticle(
                    uid=f"{source_name}:{short_hash}",
                    raw_id=short_hash,
                    source=source_name,
                    headline=headline,
                    summary=summary,
                    created_at=pub_dt,
                    matched_pairs=matched,
                )
            )
    except Exception as exc:
        print(f"[WARN] Lỗi đọc RSS {source_name}: {type(exc).__name__}: {exc}")

    return articles


def fetch_all_articles(alpaca_client: NewsClient | None, last_alpaca_at: datetime | None) -> list[NormalizedArticle]:
    all_articles: list[NormalizedArticle] = []
    try:
        all_articles.extend(fetch_alpaca_articles(alpaca_client, start=last_alpaca_at, limit=15))
    except Exception as exc:
        print(f"[WARN] Lỗi lấy tin Alpaca: {type(exc).__name__}: {exc}")

    for src_name, url in RSS_FEEDS.items():
        all_articles.extend(fetch_rss_articles(src_name, url))

    # Sắp xếp cũ -> mới để đẩy vào stream theo đúng thứ tự thời gian
    all_articles.sort(key=lambda a: a.created_at)
    return all_articles


def stream_news():
    alpaca_client = NewsClient(api_key=API_KEY, secret_key=SECRET_KEY) if (API_KEY and SECRET_KEY) else None
    producer = create_producer(BOOTSTRAP_SERVERS)

    seen_set: set[str] = set()
    seen_order: deque[str] = deque()
    last_alpaca_at: datetime | None = None

    sources_label = ", ".join((["alpaca"] if alpaca_client else []) + list(RSS_FEEDS.keys()))
    print(
        f"Bắt đầu stream tin tức [{NEWS_SYMBOLS}] từ ({sources_label}) -> "
        f"topic '{NEWS_TOPIC}' ({BOOTSTRAP_SERVERS}), chu kỳ {POLL_INTERVAL_SECONDS}s..."
    )

    try:
        while True:
            try:
                articles = fetch_all_articles(alpaca_client, last_alpaca_at)
                sent_count = 0

                for art in articles:
                    if art.uid in seen_set:
                        continue

                    seen_set.add(art.uid)
                    seen_order.append(art.uid)
                    if len(seen_order) > MAX_SEEN_IDS:
                        seen_set.discard(seen_order.popleft())

                    if art.uid.startswith("alpaca:") and (
                        last_alpaca_at is None or art.created_at > last_alpaca_at
                    ):
                        last_alpaca_at = art.created_at

                    text_for_model = (
                        f"{art.headline}. {art.summary}".strip(" .")
                        if art.summary
                        else art.headline
                    )
                    sentiment = analyze_sentiment(text_for_model)
                    ts_ms = int(art.created_at.timestamp() * 1000)

                    for pair_symbol in art.matched_pairs:
                        base_sym = pair_symbol.split("/")[0].upper()
                        payload = {
                            "news_id": f"{art.source}_{art.raw_id}_{base_sym}",
                            "symbol": pair_symbol,
                            "ts": ts_ms,
                            "headline": art.headline,
                            "source": art.source,
                            **sentiment,
                        }

                        producer.produce(
                            topic=NEWS_TOPIC,
                            key=pair_symbol.encode("utf-8"),
                            value=json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8"),
                            timestamp=ts_ms,
                            callback=on_delivery,
                        )
                        producer.poll(0)
                        sent_count += 1
                        print(
                            f"[SENT:{art.source}] {pair_symbol} | "
                            f"{sentiment['sentiment_label']} ({sentiment['sentiment_score']:+.4f}) "
                            f"| {art.headline[:60]}"
                        )

                if sent_count > 0:
                    producer.flush(timeout=5)
                else:
                    print("[INFO] Chưa có tin mới.")

            except Exception as exc:
                print(f"[WARN] Lỗi vòng lặp stream tin: {exc}")

            time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nĐang dừng news producer...")
    finally:
        producer.flush(timeout=5)
        print("Đã đóng news producer an toàn.")


if __name__ == "__main__":
    stream_news()
