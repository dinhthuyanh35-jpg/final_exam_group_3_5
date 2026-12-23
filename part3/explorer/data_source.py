"""Redpanda reader and Flink REST health check for Crypto Market Explorer."""
from typing import Any
import json
import time
import uuid

import pandas as pd
import requests
from confluent_kafka import TIMESTAMP_NOT_AVAILABLE, Consumer, KafkaError, TopicPartition

from .config import BOOTSTRAP_SERVERS, FLINK_UI_URL, LOCAL_TZ, METRICS_TOPIC, PRICES_TOPIC


def _create_consumer(enable_eof: bool = False) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"market-explorer-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "enable.partition.eof": enable_eof,
            "socket.timeout.ms": 3000,
            "session.timeout.ms": 6000,
        }
    )


def _empty_meta(topic: str, error: str | None = None) -> dict[str, Any]:
    return {
        "topic": topic,
        "exists": False,
        "partitions": 0,
        "total_messages": 0,
        "read_messages": 0,
        "error": error,
    }


def read_topic_with_meta(
    topic: str, max_messages: int = 5000, timeout_s: float = 8.0
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Đọc tối đa max_messages bản ghi cuối mỗi partition, kèm metadata topic."""
    consumer = _create_consumer(enable_eof=True)
    rows: list[dict[str, Any]] = []
    meta = _empty_meta(topic)
    try:
        topic_meta = consumer.list_topics(topic, timeout=4.0).topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            meta["error"] = str(topic_meta.error) if topic_meta else "Topic not found"
            return rows, meta

        meta["exists"] = True
        meta["partitions"] = len(topic_meta.partitions)
        assignments, remaining, total = [], 0, 0
        for pid in topic_meta.partitions:
            lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=4.0)
            total += max(0, hi - lo)
            start = max(lo, hi - max_messages)
            if hi > start:
                assignments.append(TopicPartition(topic, pid, start))
                remaining += hi - start
        meta["total_messages"] = total
        if not assignments:
            return rows, meta

        consumer.assign(assignments)
        assigned_pids = {tp.partition for tp in assignments}
        eof_pids: set[int] = set()
        deadline = time.time() + timeout_s
        while remaining > 0 and len(eof_pids) < len(assigned_pids) and time.time() < deadline:
            msg = consumer.poll(0.35)
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if err.code() == KafkaError._PARTITION_EOF:
                    eof_pids.add(msg.partition())
                continue
            remaining -= 1
            raw = msg.value()
            if not raw:
                continue
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError, AttributeError):
                continue
            if not isinstance(payload, dict):
                continue
            ts_type, ts_val = msg.timestamp()
            if ts_type != TIMESTAMP_NOT_AVAILABLE and ts_val and ts_val > 0:
                payload["_kafka_ts_ms"] = int(ts_val)
            rows.append(payload)
        meta["read_messages"] = len(rows)
    except Exception as exc:  # noqa: BLE001
        meta["error"] = str(exc)
    finally:
        consumer.close()
    return rows, meta


def check_redpanda_cluster() -> dict[str, Any]:
    consumer = _create_consumer()
    try:
        meta = consumer.list_topics(timeout=3.0)
        return {
            "online": True,
            "broker_count": len(meta.brokers),
            "topics": sorted(t for t in meta.topics if not t.startswith("_")),
            "error": None,
        }
    except Exception as exc:  # noqa: BLE001
        return {"online": False, "broker_count": 0, "topics": [], "error": str(exc)}
    finally:
        consumer.close()


def check_flink_jobs(timeout_s: float = 2.5) -> dict[str, Any]:
    """Hỏi trạng thái job thật qua REST API của Flink JobManager."""
    try:
        resp = requests.get(f"{FLINK_UI_URL}/jobs/overview", timeout=timeout_s)
        resp.raise_for_status()
        return {"online": True, "jobs": resp.json().get("jobs", []), "error": None}
    except Exception as exc:  # noqa: BLE001
        return {"online": False, "jobs": [], "error": str(exc)}


def _coerce_numeric(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    for col in cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def _to_epoch_ms(series: pd.Series) -> pd.Series:
    # Dùng .timestamp() để không phụ thuộc đơn vị lưu nội bộ của pandas (ns/us/ms)
    return pd.to_numeric(
        series.apply(lambda x: int(x.timestamp() * 1000) if pd.notna(x) else None),
        errors="coerce",
    )


def normalize_prices(rows: list[dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    if not {"symbol", "ts", "open", "high", "low", "close"}.issubset(df.columns):
        return pd.DataFrame()
    df = _coerce_numeric(df, ["ts", "open", "high", "low", "close", "volume", "_kafka_ts_ms"])
    df["volume"] = df["volume"].fillna(0.0).clip(lower=0.0) if "volume" in df.columns else 0.0
    df["time"] = pd.to_datetime(df["ts"], unit="ms", utc=True, errors="coerce").dt.tz_convert(LOCAL_TZ)
    df = (
        df.dropna(subset=["symbol", "time", "open", "high", "low", "close"])
        .sort_values("time")
        .drop_duplicates(["symbol", "ts"], keep="last")
        .reset_index(drop=True)
    )
    df["quote_volume_usd"] = df["volume"] * df["close"]
    df["bar_range_pct"] = (df["high"] - df["low"]) / df["open"].where(df["open"] > 0) * 100.0
    return df


def normalize_metrics(rows: list[dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    required = {"symbol", "metric_time", "window_start", "window_end",
                "open_price", "high_price", "low_price", "close_price"}
    if not required.issubset(df.columns):
        return pd.DataFrame()
    df = _coerce_numeric(df, [
        "open_price", "high_price", "low_price", "close_price", "avg_price", "volume",
        "quote_volume_usd", "bar_count", "bar_range_pct", "avg_range_pct_20",
        "sma_20", "rsi_14", "_kafka_ts_ms",
    ])
    for src, dst in (("metric_time", "time"), ("window_start", "window_start_dt"), ("window_end", "window_end_dt")):
        df[dst] = pd.to_datetime(df[src], utc=True, errors="coerce").dt.tz_convert(LOCAL_TZ)

    # Độ trễ = thời điểm Flink ghi bản ghi vào Kafka - mốc đóng cửa sổ (window_end)
    if "_kafka_ts_ms" in df.columns:
        lat = (df["_kafka_ts_ms"] - _to_epoch_ms(df["window_end_dt"])) / 1000.0
        df["processing_latency_s"] = lat.where((lat >= 0) & (lat <= 3600))

    return (
        df.dropna(subset=["symbol", "time", "open_price", "high_price", "low_price", "close_price"])
        .sort_values("time")
        .drop_duplicates(["symbol", "time"], keep="last")
        .reset_index(drop=True)
    )


def fetch_explorer_snapshot(max_messages: int = 5000) -> dict[str, Any]:
    """Một lần đọc: trạng thái Redpanda, Flink và dữ liệu hai topic giá."""
    redpanda = check_redpanda_cluster()
    flink = check_flink_jobs()
    if redpanda["online"]:
        price_rows, price_meta = read_topic_with_meta(PRICES_TOPIC, max_messages)
        metric_rows, metric_meta = read_topic_with_meta(METRICS_TOPIC, max_messages)
    else:
        price_rows, price_meta = [], _empty_meta(PRICES_TOPIC, redpanda["error"])
        metric_rows, metric_meta = [], _empty_meta(METRICS_TOPIC, redpanda["error"])
    return {
        "prices": normalize_prices(price_rows),
        "metrics": normalize_metrics(metric_rows),
        "price_meta": price_meta,
        "metric_meta": metric_meta,
        "redpanda": redpanda,
        "flink": flink,
        "fetched_at": pd.Timestamp.now(tz=LOCAL_TZ),
    }
