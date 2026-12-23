# Hướng dẫn cài đặt & chạy Part 3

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

## 5. Bản chất chấm điểm cảm xúc (FinBERT) & Quản trị rủi ro

### 5.1. Thu thập tin tức đa nguồn (`market_producer.py`)
Để tránh thiếu tin khi chỉ dùng 1 nguồn, hệ thống thu thập đồng thời từ **3 nguồn tin tiếng Anh** (đều miễn phí):
- **Alpaca News API** (`source = "alpaca"` / `"benzinga"`): lọc ngữ cảnh crypto chặt để loại tin chứng khoán trùng mã.
- **Cointelegraph RSS** (`source = "cointelegraph"`): nguồn RSS công khai, không cần API key.
- **Decrypt RSS** (`source = "decrypt"`): nguồn RSS công khai, không cần API key.

Mỗi bài báo được ánh xạ về đúng 5 mã chuẩn (`BTC/USD`, `ETH/USD`, `SOL/USD`, `DOGE/USD`, `XRP/USD`), tách thành từng gói tin riêng kèm `news_id = "{source}_{id}_{base}"` chống trùng rồi đẩy vào topic `market-news`.

### 5.2. Cách tính điểm cảm xúc & quyết định nhãn (`POSITIVE` / `NEGATIVE` / `NEUTRAL`)
Model **`ProsusAI/finbert`** (lượng tử hóa **ONNX INT8**, chạy offline trên CPU) nhận đầu vào là `headline + summary` (tối đa 128 token) và xuất ra 3 giá trị điểm thô (*logits*) $(z_{\text{pos}}, z_{\text{neg}}, z_{\text{neu}})$:

1. **Chuyển `logits` sang xác suất bằng hàm Softmax** (tổng 3 xác suất bằng `1.0`):
   $$P(c_i) = \frac{e^{z_i - \max(z)}}{\sum_j e^{z_j - \max(z)}}$$
2. **Cách quyết định nhãn (`sentiment_label`):**
   - Chọn **nhãn có xác suất cao nhất** ($\arg\max$ trong 3 lớp `positive`, `negative`, `neutral`), viết hoa thành `POSITIVE`, `NEGATIVE`, hoặc `NEUTRAL`.
   - *Ví dụ:* Nếu `P(pos) = 0.25`, `P(neg) = 0.05`, `P(neu) = 0.70` $\rightarrow$ nhãn là **`NEUTRAL`** (vì `0.70` lớn nhất).
3. **Cách tính hệ số cảm xúc tổng hợp (`sentiment_score`):**
   $$\text{sentiment\_score} = \text{round}\big(P(\text{positive}) - P(\text{negative}),\ 4\big)$$
   - Giá trị nằm trong đoạn **`[-1.0, +1.0]`**:
     - Gần **`+1.0`**: tin rất tích cực (*bullish*).
     - Gần **`0.0`**: tin trung tính (hoặc xác suất tích cực và tiêu cực cân bằng nhau).
     - Gần **`-1.0`**: tin rất tiêu cực (*bearish*).
   - *Lưu ý:* Một bài báo vẫn có thể mang nhãn `NEUTRAL` (VD `P(neu)=0.60`, `P(pos)=0.35`, `P(neg)=0.05`) nhưng có `sentiment_score = +0.30` — giúp lưu lại mức độ nghiêng tích cực/tiêu cực mượt hơn thay vì chỉ có 3 mức rời rạc.

### 5.3. Cách sử dụng cảm xúc trong Flink (`ddl.sql`) — Risk Gate
- Flink tính trung bình trượt `sentiment_score` trong **6 giờ gần nhất** theo từng mã (`avg_sentiment`). Nếu quá 6 giờ không có tin mới, điểm tự trả về `0.0` (trung lập).
- **Lớp 1 (Tín hiệu từ giá):**
  - `close > sma_20` và `rsi_14 < 70` $\rightarrow$ xét `BUY`.
  - `close < sma_20` và `rsi_14 > 30` $\rightarrow$ xét `SELL`.
- **Lớp 2 (Điểm chặn rủi ro FinBERT, ngưỡng ±0.30):**
  - Giá xét `BUY` nhưng `avg_sentiment <= -0.30` $\rightarrow$ chặn về `HOLD`.
  - Giá xét `SELL` nhưng `avg_sentiment >= +0.30` $\rightarrow$ chặn về `HOLD`.

### 5.4. Quản trị rủi ro khi đặt lệnh (`signal_handler.py`)
Flink chỉ phát tín hiệu thị trường (`BUY`/`SELL`/`HOLD`); tầng `signal_handler.py` giữ kết nối trực tiếp với **Alpaca Paper Trading** và áp dụng 3 lớp kiểm soát trước khi đặt lệnh:
1. **Lớp 1 — Trạng thái vị thế & Chống giật lệnh:** Chặn mua đúp khi đã có vị thế mở, bỏ qua tín hiệu cũ quá `300s`, nghỉ cooldown `300s` giữa 2 lần giao dịch cùng mã.
2. **Lớp 2 — Định cỡ vị thế theo rủi ro (*Risk-Based Position Sizing*):**
   $$\text{Notional} = \min\left(\frac{\text{Equity} \times 0.2\%}{\text{SL\%}} \times m(\text{sent}),\ \text{Equity} \times 10\%\right)$$
   - `SL%` đặt theo độ biến động từng đồng: `BTC/USD`, `ETH/USD` (`2%`); `SOL/USD`, `XRP/USD` (`3%`); `DOGE/USD` (`4%`).
   - Hệ số co giãn theo cảm xúc $m(\text{sent}) = \text{clip}(1.0 + 0.35 \cdot \text{avg\_sentiment},\ 0.60,\ 1.25)$.
3. **Lớp 4 — Thoát lệnh chủ động (*Active Exit*, kiểm tra trên mọi bản ghi kể cả `HOLD`):**
   - **Hard Stop-Loss:** Đóng vị thế ngay khi lỗ chạm `-SL%` từ `avg_entry_price` (tránh kẹt lệnh khi giá sập kéo `RSI < 30`).
   - **Trailing Stop:** Khi lãi đạt đỉnh $\ge +1.5\%$ rồi tụt $\ge 1.0\%$ từ đỉnh $\rightarrow$ chốt lời bảo vệ lãi.
   - **Event Stop:** Khi đang cầm vị thế mà `avg_sentiment <= -0.50` $\rightarrow$ đóng vị thế khẩn cấp.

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

