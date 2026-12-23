# Hướng dẫn cài đặt & chạy Part 3

## 0. Crypto Market Explorer — phạm vi hiện tại (cập nhật mới nhất)

Hệ thống theo dõi, khám phá và so sánh 5 cặp crypto (`BTC/USD`, `ETH/USD`, `SOL/USD`, `DOGE/USD`, `XRP/USD`) gần thời gian thực.
**Tạm thời không dùng** tin tức / FinBERT / tín hiệu BUY-SELL-HOLD (xem `legacy/README.md`).

```
Alpaca Crypto API ──► pipeline/price_producer.py ──► Redpanda: crypto-prices
                                                        │
                         Apache Flink (ddl.sql, TUMBLE 1 phút: OHLCV, giá TB/cao/thấp, SMA-20, RSI-14)
                                                        │
                                                        ▼
                                        Redpanda: market-metrics-1m ──► Streamlit (app_dashboard.py)
```

| Topic | Schema JSON |
|---|---|
| `crypto-prices` | `{symbol, ts, open, high, low, close, volume, source}` *(ts: epoch ms UTC, mốc mở nến 1 phút)* |
| `market-metrics-1m` | `{symbol, metric_time, window_start, window_end, open_price, high_price, low_price, close_price, avg_price, volume, quote_volume_usd, bar_count, bar_range_pct, avg_range_pct_20, sma_20, rsi_14}` *(thời gian ISO-8601 UTC)* |

**Cấu trúc code giao diện:**

| File | Vai trò |
|---|---|
| `app_dashboard.py` | Giao diện Streamlit (5 tab: Tổng quan, Khám phá giá, So sánh, Hoạt động thị trường, Giám sát hệ thống) |
| `explorer/config.py` | Cấu hình (.env), khoảng thời gian, màu, hàm định dạng |
| `explorer/data_source.py` | Đọc Redpanda, kiểm tra broker và REST API của Flink |
| `explorer/analytics.py` | Tính toán thuần từ dữ liệu thật: KPI, Market Pulse, chuẩn hóa so sánh, phát hiện bất thường, sức khỏe hệ thống |
| `explorer/charts.py` | Biểu đồ Plotly |

**Chạy:** (Docker Desktop đang bật, tại thư mục `part3`)

```powershell
docker compose up -d                     # Redpanda + Flink, tự nộp ddl.sql
..\.venv\Scripts\Activate
python pipeline\price_producer.py        # terminal 1
streamlit run app_dashboard.py           # terminal 2 -> http://localhost:8501
```

Nếu Flink đang chạy job cũ (`crypto-sma20-rsi14-riskgate`), hủy nó trên http://localhost:8081 rồi nộp lại: `docker compose run --rm sql-client`.

> Khung tổng hợp hiện có: **1 phút**. Khung 1 giây / 5 giây chưa hỗ trợ vì nguồn Alpaca miễn phí chỉ trả nến 1 phút.
> Các mục 4–8 bên dưới mô tả phiên bản trước (có tin tức và tín hiệu), giữ lại để tham khảo.

---

## 1. Cài đặt môi trường ảo

Nhập vào terminal:

```powershell
python -m venv .venv
.venv/Scripts/Activate
```

---

## 2. Cài các thư viện

```powershell
pip install -r requirements.txt
```

---

## 3. Truy cập vào thư mục `part3` để làm bài

```powershell
cd part3
```

- `cd`: di chuyển giữa các thư mục.
- `cd ..`: di chuyển về thư mục trước đó.

---

## 4. Các bước cài model đọc cảm xúc tài chính

1. Vào terminal, cài thư viện:
   ```powershell
   pip install "optimum[onnxruntime]" transformers numpy
   ```

2. Tạo file `build_onnx_int8.py` *(lỗi cài thư viện không ảnh hưởng, cài được `optimum` là được)*:
   ```python
   from optimum.onnxruntime import ORTModelForSequenceClassification, ORTQuantizer
   from optimum.onnxruntime.configuration import AutoQuantizationConfig
   from transformers import AutoTokenizer

   # Đổi sang "mrm8488/distilroberta-finetuned-financial-news-sentiment-analysis" nếu muốn nhẹ hơn nữa
   MODEL_ID = "ProsusAI/finbert"
   FP32_DIR = "models/finbert_fp32"
   INT8_DIR = "models/finbert_int8"

   model = ORTModelForSequenceClassification.from_pretrained(MODEL_ID, export=True)
   tokenizer = AutoTokenizer.from_pretrained(MODEL_ID)

   model.save_pretrained(FP32_DIR)
   tokenizer.save_pretrained(INT8_DIR)

   quantizer = ORTQuantizer.from_pretrained(FP32_DIR)
   qconfig = AutoQuantizationConfig.avx2(is_static=False, per_channel=False)
   quantizer.quantize(save_dir=INT8_DIR, quantization_config=qconfig)
   print("Đã xuất xong model ONNX INT8 tại:", INT8_DIR)
   ```

3. Sau đó chạy file *(với điều kiện đã cài thư viện, đang dùng môi trường ảo và đang ở thư mục `part3` bằng lệnh `cd part3`)*:
   ```powershell
   python build_onnx_int8.py
   ```
   Chạy file `build_onnx_int8.py` để tạo thư mục `models/finbert_int8/` *(xong có thể xóa thư mục `finbert_fp32` cho nhẹ ổ)*.

---

## 5. Quy luật tính chỉ số cảm xúc

> *(viết 1 chút về quy luật tính chỉ số cảm xúc — trong docs)*

---

## 6. Chạy Docker

- **Khởi động Docker:**
  ```powershell
  docker compose up -d --build
  ```
- **Kiểm tra trạng thái Docker:**
  ```powershell
  docker ps
  ```
- **Truy cập giao diện:**
  - Redpanda: http://localhost:8080
  - Flink Web: http://localhost:8081
`docker compose up -d --build` tự nộp toàn bộ `ddl.sql` lên Flink. SQL Client thoát sau khi nộp job; đó là bình thường. Kiểm tra log bằng `docker compose logs sql-client` và trạng thái job tại http://localhost:8081.

---

## 7. Update — Trình tự chạy thử toàn bộ luồng

1. **Bật Docker** *(tại thư mục `part3/`)*:
   ```powershell
   docker compose up -d --build
   ```

2. **Chạy 2 Producer** *(ở 2 terminal riêng, đã bật `.venv`)*:
   ```powershell
   python part3\pipeline\price_producer.py
   python part3\pipeline\market_producer.py
   ```

3. **Theo dõi job Flink SQL** *(đã tự được nộp khi khởi động Docker)*:
   ```powershell
   docker compose logs sql-client
   ```

Muốn nộp lại toàn bộ DDL thủ công, chạy `docker compose run --rm sql-client` (không thêm `-f` vì lệnh đã được cấu hình trong service). Mở **Flink UI** (http://localhost:8081) và **Redpanda Console** (http://localhost:8080) để kiểm tra job và topic `trading-signals`.

---

## 8. Bàn giao phần còn lại (FastAPI & Streamlit)

**Mục đích cuối cùng:** Biến luồng dữ liệu chạy ngầm trong Redpanda/Flink thành **API chuẩn** (FastAPI giữ cache RAM, tránh Streamlit tạo lại Kafka Consumer mỗi lần refresh) và **Dashboard trực quan real-time** (Streamlit hiển thị giá, cảm xúc FinBERT và tín hiệu `BUY/SELL/HOLD` cho demo & báo cáo).

### Hợp đồng dữ liệu JSON (Redpanda host: `localhost:9093`)

| Topic | Schema JSON |
|---|---|
| `crypto-prices` | `{symbol, ts, open, high, low, close, volume, source}` *(ts: epoch ms UTC)* |
| `market-news` | `{news_id, symbol, ts, headline, source, sentiment_score, sentiment_label}` *(symbol dạng `BTC/USD`)* |
| `trading-signals` | `{symbol, signal_time, close_price, sma_20, rsi_14, avg_sentiment, signal}` *(signal_time: ISO-8601 UTC)* |

### Phần việc cần làm tiếp
1. **Backend (`part3/api.py` — FastAPI):**
   - Chạy background thread `confluent_kafka.Consumer` đọc 3 topic trên vào `deque(maxlen=500)` (có `threading.Lock`).
   - Mở 4 endpoint: `GET /health`, `GET /prices?symbol=&limit=`, `GET /news?symbol=&limit=`, `GET /signals?symbol=&limit=`.
2. **Dashboard (`part3/app_dashboard.py` — Streamlit + Plotly):**
   - Gọi 4 endpoint từ FastAPI (có auto-refresh 2s–10s).
   - Hiển thị: bộ chọn 5 mã crypto, thẻ KPI (giá, điểm cảm xúc, tín hiệu hiện tại), biểu đồ giá + SMA-20 + điểm `BUY/SELL`, biểu đồ/bảng tin tức cảm xúc và bảng lịch sử tín hiệu.

