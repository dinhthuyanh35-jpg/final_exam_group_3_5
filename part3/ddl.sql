SET 'pipeline.name' = 'crypto-market-explorer-1m';
-- Tránh treo watermark khi nguồn dữ liệu tạm yên lặng
SET 'table.exec.source.idle-timeout' = '10 s';

-- ============================================================================
-- CRYPTO MARKET EXPLORER — Flink SQL job (chỉ dữ liệu giá, không tin tức)
-- Logic cũ (cảm xúc FinBERT + tín hiệu BUY/SELL/HOLD) được bảo lưu tại:
--   part3/legacy/ddl_signals_with_sentiment.sql
-- ============================================================================

-- 1. BẢNG ĐẦU VÀO: nến 1 phút của 5 mã crypto (Topic: crypto-prices)
CREATE TABLE crypto_prices (
    symbol STRING,
    ts BIGINT,
    `open` DOUBLE,
    high DOUBLE,
    low DOUBLE,
    `close` DOUBLE,
    volume DOUBLE,
    `source` STRING,
    event_time AS TO_TIMESTAMP_LTZ(ts, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'crypto-prices',
    'properties.bootstrap.servers' = 'redpanda-1:29092,redpanda-2:29093',
    'properties.group.id' = 'crypto-explorer-prices-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- 2. BẢNG ĐẦU RA: chỉ số thị trường cửa sổ 1 phút (Topic: market-metrics-1m)
CREATE TABLE market_metrics_1m_sink (
    symbol STRING,
    metric_time TIMESTAMP_LTZ(3),
    window_start TIMESTAMP_LTZ(3),
    window_end TIMESTAMP_LTZ(3),
    open_price DOUBLE,
    high_price DOUBLE,
    low_price DOUBLE,
    close_price DOUBLE,
    avg_price DOUBLE,
    volume DOUBLE,
    quote_volume_usd DOUBLE,
    bar_count BIGINT,
    bar_range_pct DOUBLE,
    avg_range_pct_20 DOUBLE,
    sma_20 DOUBLE,
    rsi_14 DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'market-metrics-1m',
    'properties.bootstrap.servers' = 'redpanda-1:29092,redpanda-2:29093',
    'key.format' = 'raw',
    'key.fields' = 'symbol',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- 3. TỔNG HỢP CỬA SỔ TUMBLE 1 PHÚT: OHLCV + giá trung bình / cao / thấp
CREATE TEMPORARY VIEW ohlcv_1m AS
SELECT
    symbol,
    window_start,
    window_end,
    window_time,
    FIRST_VALUE(`open`) AS open_price,
    MAX(high) AS high_price,
    MIN(low) AS low_price,
    LAST_VALUE(`close`) AS close_price,
    AVG((`open` + high + low + `close`) / 4.0) AS avg_price,
    SUM(COALESCE(volume, 0.0)) AS volume,
    COUNT(*) AS bar_count
FROM TABLE(
    TUMBLE(TABLE crypto_prices, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY symbol, window_start, window_end, window_time;

-- 4. CHỈ BÁO MÔ TẢ: Cutler's RSI-14 và biên độ nến (%)
CREATE TEMPORARY VIEW market_rsi_view AS
SELECT
    symbol, window_start, window_end, window_time,
    open_price, high_price, low_price, close_price, avg_price, volume, bar_count,
    CASE
        WHEN open_price > 0.0 THEN ((high_price - low_price) / open_price) * 100.0
        ELSE 0.0
    END AS bar_range_pct,
    CASE
        WHEN avg_loss = 0.0 AND avg_gain = 0.0 THEN 50.0
        WHEN avg_loss = 0.0 THEN 100.0
        ELSE 100.0 - (100.0 / (1.0 + (avg_gain / avg_loss)))
    END AS rsi_14
FROM (
    SELECT
        symbol, window_start, window_end, window_time,
        open_price, high_price, low_price, close_price, avg_price, volume, bar_count,
        AVG(CASE WHEN close_price > open_price THEN close_price - open_price ELSE 0.0 END) OVER w14 AS avg_gain,
        AVG(CASE WHEN close_price < open_price THEN open_price - close_price ELSE 0.0 END) OVER w14 AS avg_loss
    FROM ohlcv_1m
    WINDOW w14 AS (
        PARTITION BY symbol
        ORDER BY window_time
        ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
    )
);

-- 5. SMA-20, biên độ trung bình 20 nến, khối lượng quy đổi USD -> market-metrics-1m
INSERT INTO market_metrics_1m_sink
SELECT
    symbol,
    window_end AS metric_time,
    window_start,
    window_end,
    ROUND(open_price, 6),
    ROUND(high_price, 6),
    ROUND(low_price, 6),
    ROUND(close_price, 6),
    ROUND(avg_price, 6),
    ROUND(volume, 6),
    ROUND(volume * close_price, 4),
    bar_count,
    ROUND(bar_range_pct, 4),
    ROUND(AVG(bar_range_pct) OVER w20, 4),
    ROUND(AVG(close_price) OVER w20, 6),
    ROUND(rsi_14, 2)
FROM market_rsi_view
WINDOW w20 AS (
    PARTITION BY symbol
    ORDER BY window_time
    ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
);
