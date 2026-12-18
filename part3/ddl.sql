SET 'pipeline.name' = 'crypto-sma20-rsi14-riskgate';
-- Bắt buộc có: tránh treo watermark khi topic market-news lâu không có tin mới
SET 'table.exec.source.idle-timeout' = '10 s';

-- ============================================================================
-- 1. BẢNG ĐẦU VÀO: Luồng giá 5 mã crypto (Topic: crypto-prices)
-- ============================================================================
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
    'properties.group.id' = 'crypto-prices-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- ============================================================================
-- 2. BẢNG ĐẦU VÀO: Luồng tin tức FinBERT (Topic: market-news)
-- ============================================================================
CREATE TABLE market_news (
    news_id STRING,
    symbol STRING,
    ts BIGINT,
    headline STRING,
    `source` STRING,
    sentiment_score DOUBLE,
    sentiment_label STRING,
    event_time AS TO_TIMESTAMP_LTZ(ts, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'market-news',
    'properties.bootstrap.servers' = 'redpanda-1:29092,redpanda-2:29093',
    'properties.group.id' = 'market-news-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- ============================================================================
-- 3. BẢNG ĐẦU RA: Luồng tín hiệu giao dịch (Topic: trading-signals)
-- ============================================================================
CREATE TABLE trading_signals_sink (
    symbol STRING,
    signal_time TIMESTAMP_LTZ(3),
    close_price DOUBLE,
    sma_20 DOUBLE,
    rsi_14 DOUBLE,
    avg_sentiment DOUBLE,
    signal STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'trading-signals',
    'properties.bootstrap.servers' = 'redpanda-1:29092,redpanda-2:29093',
    'key.format' = 'raw',
    'key.fields' = 'symbol',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- ============================================================================
-- 4. TÍNH CHỈ BÁO KỸ THUẬT: Cutler's RSI-14 -> SMA-20 (không dùng LAG, không JOIN)
-- ============================================================================
CREATE TEMPORARY VIEW rsi_14_view AS
SELECT
    symbol,
    ts AS price_ts,
    event_time,
    close_price,
    CASE
        WHEN avg_loss = 0.0 AND avg_gain = 0.0 THEN 50.0
        WHEN avg_loss = 0.0 THEN 100.0
        ELSE 100.0 - (100.0 / (1.0 + (avg_gain / avg_loss)))
    END AS rsi_14
FROM (
    SELECT
        symbol,
        ts,
        event_time,
        `close` AS close_price,
        AVG(CASE WHEN `close` > `open` THEN `close` - `open` ELSE 0.0 END) OVER w14 AS avg_gain,
        AVG(CASE WHEN `close` < `open` THEN `open` - `close` ELSE 0.0 END) OVER w14 AS avg_loss
    FROM crypto_prices
    WINDOW w14 AS (
        PARTITION BY symbol
        ORDER BY event_time
        ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
    )
);

CREATE TEMPORARY VIEW tech_indicators AS
SELECT
    symbol,
    price_ts,
    event_time,
    close_price,
    AVG(close_price) OVER (
        PARTITION BY symbol
        ORDER BY event_time
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) AS sma_20,
    rsi_14
FROM rsi_14_view;

-- ============================================================================
-- 5. TỔNG HỢP CẢM XÚC FINBERT (Trung bình 6 giờ gần nhất cho từng mã)
-- ============================================================================
CREATE TEMPORARY VIEW news_rolling_sentiment AS
SELECT
    symbol,
    ts AS news_ts,
    event_time,
    AVG(sentiment_score) OVER (
        PARTITION BY symbol
        ORDER BY event_time
        RANGE BETWEEN INTERVAL '6' HOUR PRECEDING AND CURRENT ROW
    ) AS avg_sentiment
FROM market_news;

CREATE TEMPORARY VIEW latest_news_sentiment AS
SELECT symbol, news_ts, event_time, avg_sentiment
FROM (
    SELECT
        symbol,
        news_ts,
        event_time,
        avg_sentiment,
        ROW_NUMBER() OVER (
            PARTITION BY symbol
            ORDER BY event_time DESC
        ) AS row_num
    FROM news_rolling_sentiment
)
WHERE row_num = 1;

-- ============================================================================
-- 6. GHÉP LUỒNG GIÁ + ĐIỂM CHẶN RỦI RO FINBERT (±0.30, hết hạn sau 6 giờ)
-- ============================================================================
CREATE TEMPORARY VIEW joined_features AS
SELECT
    t.symbol,
    t.event_time AS signal_time,
    t.close_price,
    t.sma_20,
    t.rsi_14,
    CASE
        WHEN n.news_ts IS NOT NULL AND (t.price_ts - n.news_ts) <= 21600000
            THEN n.avg_sentiment
        ELSE 0.0
    END AS effective_sentiment
FROM tech_indicators AS t
LEFT JOIN latest_news_sentiment FOR SYSTEM_TIME AS OF t.event_time AS n
    ON t.symbol = n.symbol;

-- ============================================================================
-- 7. XUẤT TÍN HIỆU RA TOPIC trading-signals
-- ============================================================================
INSERT INTO trading_signals_sink
SELECT
    symbol,
    signal_time,
    ROUND(close_price, 4) AS close_price,
    ROUND(sma_20, 4) AS sma_20,
    ROUND(rsi_14, 2) AS rsi_14,
    ROUND(effective_sentiment, 4) AS avg_sentiment,
    CASE
        WHEN close_price > sma_20 AND rsi_14 < 70.0 THEN
            CASE
                WHEN effective_sentiment <= -0.30 THEN 'HOLD'
                ELSE 'BUY'
            END
        WHEN close_price < sma_20 AND rsi_14 > 30.0 THEN
            CASE
                WHEN effective_sentiment >= 0.30 THEN 'HOLD'
                ELSE 'SELL'
            END
        ELSE 'HOLD'
    END AS signal
FROM joined_features;
