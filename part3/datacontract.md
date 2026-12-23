

## 1. Quy ước chung bắt buộc (Global Rules)

* **5 mã chuẩn (`symbol`):** Bắt buộc viết hoa, có dấu gạch chéo và khớp từng ký tự ở mọi tầng:
  `BTC/USD`, `ETH/USD`, `SOL/USD`, `DOGE/USD`, `XRP/USD`
  *(Nếu lấy từ `yfinance` trả về `BTC-USD`, Producer phải đổi sang `BTC/USD` trước khi gửi.)*
* **Tên topic Redpanda đang hoạt động (Crypto Market Explorer):** `crypto-prices`, `market-metrics-1m`.
  *(Các topic cũ `market-news`, `trading-signals` tạm tách sang `part3/legacy/` để bảo lưu cho giai đoạn tích hợp lại sau.)*
* **Kafka Message Key:** Luôn đặt là chuỗi `symbol` (ví dụ `"BTC/USD"`) để mọi bản ghi của cùng một đồng đi vào đúng một partition, giữ nguyên thứ tự thời gian.
* **Múi giờ & Định dạng thời gian (100% UTC):**
  * **Topic đầu vào (`crypto-prices`):** Dùng **Epoch milliseconds UTC** (số nguyên 13 chữ số, kiểu `BIGINT`, ví dụ `1797579300000`) để Flink SQL chuyển thẳng bằng `TO_TIMESTAMP_LTZ(ts, 3)` mà không lỗi chuỗi ngày giờ.
  * **Topic đầu ra (`market-metrics-1m`):** Dùng chuỗi **ISO-8601 UTC** (định dạng `YYYY-MM-DDTHH:MM:SSZ`, ví dụ `"2026-12-22T15:57:00Z"`) để Streamlit vẽ trực tiếp lên trục thời gian biểu đồ và đo độ trễ xử lý.
* **Cấm `NaN` và `null` ở các trường số:**
  * Producer bắt buộc gọi `json.dumps(payload, allow_nan=False)` để chặn ngay từ nguồn nếu lọt `NaN`.
  * Nếu bản ghi giá thiếu `open`, `high`, `low` hoặc `close` $\rightarrow$ **bỏ qua gói tin**. Nếu thiếu `volume` $\rightarrow$ ép về `0.0`.
* **Xử lý tin tức đa mã & thiếu tin:**
  * Một bài báo nhắc tới nhiều đồng (ví dụ cả BTC và ETH) phải được `producer_news.py` tách thành **nhiều bản ghi riêng biệt** theo từng `symbol` trước khi đẩy vào `market-news`.
  * Nếu đồng nào chưa có tin tức trong cửa sổ 6 giờ gần nhất, Flink SQL tự gán `avg_sentiment = 0.0` (trung lập) qua `LEFT JOIN` và `COALESCE`.

---

## 2. Schema chi tiết cho 3 Topic Redpanda

### Topic 1: `crypto-prices`
* **Chiều dữ liệu:** `producer_crypto.py` (Alpaca / yfinance) $\rightarrow$ Redpanda $\rightarrow$ Apache Flink SQL & FastAPI.
* **Yêu cầu khởi động:** Nạp mồi (*seed*) tối thiểu **20 nến lịch sử** cho mỗi mã để Flink tính được ngay `sma_20` và `rsi_14`.

| Tên trường | Kiểu JSON | Kiểu Flink SQL | Ràng buộc / Miền giá trị | Mô tả |
| :--- | :--- | :--- | :--- | :--- |
| `symbol` | `string` | `STRING` | Bắt buộc; 1 trong 5 mã chuẩn | Mã cặp tiền mã hóa |
| `ts` | `integer` | `BIGINT` | Bắt buộc; Epoch ms UTC (13 chữ số) | Thời điểm đóng/ghi nhận nến |
| `open` | `number` | `DOUBLE` | Bắt buộc; số thực dương, không `null`/`NaN` | Giá mở cửa (USD) |
| `high` | `number` | `DOUBLE` | Bắt buộc; lớn hơn hoặc bằng `low` | Giá cao nhất trong nến (USD) |
| `low` | `number` | `DOUBLE` | Bắt buộc; số thực dương | Giá thấp nhất trong nến (USD) |
| `close` | `number` | `DOUBLE` | Bắt buộc; số thực dương | Giá đóng cửa (USD) |
| `volume` | `number` | `DOUBLE` | Bắt buộc; từ `0.0` trở lên | Khối lượng giao dịch trong nến |
| `source` | `string` | `STRING` | `"alpaca"` hoặc `"yfinance"` | Nguồn dữ liệu giá |

**Mẫu JSON chuẩn (`key = "BTC/USD"`):**
```json
{
  "symbol": "BTC/USD",
  "ts": 1797579300000,
  "open": 95210.0,
  "high": 95420.5,
  "low": 95190.0,
  "close": 95400.0,
  "volume": 12.45,
  "source": "alpaca"
}
```

---

---

### Topic 2 (Đang hoạt động): `market-metrics-1m`
* **Chiều dữ liệu:** Apache Flink SQL (`part3/ddl.sql`, job `crypto-market-explorer-1m`, cửa sổ `TUMBLE` 1 phút) $\rightarrow$ Redpanda $\rightarrow$ Streamlit (`part3/app_dashboard.py`).

| Tên trường | Kiểu JSON | Kiểu Flink SQL | Mô tả |
| :--- | :--- | :--- | :--- |
| `symbol` | `string` | `STRING` | Mã cặp tiền mã hóa chuẩn |
| `metric_time` | `string` | `TIMESTAMP_LTZ(3)` | Mốc đóng cửa sổ (`window_end`, ISO-8601 UTC) |
| `window_start` | `string` | `TIMESTAMP_LTZ(3)` | Mốc mở cửa sổ 1 phút (ISO-8601 UTC) |
| `window_end` | `string` | `TIMESTAMP_LTZ(3)` | Mốc đóng cửa sổ 1 phút (ISO-8601 UTC) |
| `open_price` | `number` | `DOUBLE` | Giá mở cửa đầu cửa sổ (làm tròn 6 số lẻ) |
| `high_price` | `number` | `DOUBLE` | Giá cao nhất trong cửa sổ 1 phút |
| `low_price` | `number` | `DOUBLE` | Giá thấp nhất trong cửa sổ 1 phút |
| `close_price` | `number` | `DOUBLE` | Giá đóng cửa cuối cửa sổ |
| `avg_price` | `number` | `DOUBLE` | Giá trung bình đại diện nến OHLC4 `(open + high + low + close) / 4` |
| `volume` | `number` | `DOUBLE` | Tổng khối lượng (coin) trong cửa sổ |
| `quote_volume_usd` | `number` | `DOUBLE` | Khối lượng quy đổi ước tính (`volume * close_price`) |
| `bar_count` | `integer` | `BIGINT` | Số bản ghi đầu vào được gộp trong cửa sổ |
| `bar_range_pct` | `number` | `DOUBLE` | Biên độ nến `((high - low) / open) * 100` (%) |
| `avg_range_pct_20` | `number` | `DOUBLE` | Trung bình biên độ 20 nến gần nhất (%) |
| `sma_20` | `number` | `DOUBLE` | Trung bình trượt 20 nến gần nhất |
| `rsi_14` | `number` | `DOUBLE` | Cutler's RSI 14 nến gần nhất (`[0.0, 100.0]`) |

---

### Topic Legacy (Tạm tách sang `part3/legacy/`): `market-news` & `trading-signals`
*(Giữ lại đặc tả dưới đây để phục vụ giai đoạn tích hợp lại cảm xúc & tín hiệu khi có yêu cầu.)*

### Topic 2 (Legacy): `market-news`
* **Chiều dữ liệu:** `producer_news.py` (Alpaca News / RSS + FinBERT ONNX INT8) $\rightarrow$ Redpanda $\rightarrow$ Apache Flink SQL & FastAPI.
* **Yêu cầu khởi động:** Nạp mồi tin tức gần đây trước khi bật `producer_crypto.py` và lưu `seen_ids` để không gửi lặp tin cũ.

| Tên trường | Kiểu JSON | Kiểu Flink SQL | Ràng buộc / Miền giá trị | Mô tả |
| :--- | :--- | :--- | :--- | :--- |
| `news_id` | `string` | `STRING` | Bắt buộc; duy nhất cho mỗi cặp (bài báo + mã) | ID chống trùng tin |
| `symbol` | `string` | `STRING` | Bắt buộc; 1 trong 5 mã chuẩn | Mã crypto được nhắc tới |
| `ts` | `integer` | `BIGINT` | Bắt buộc; Epoch ms UTC (13 chữ số) | Thời gian xuất bản tin tức |
| `headline` | `string` | `STRING` | Bắt buộc; chuỗi tiếng Anh không rỗng | Tiêu đề tin đưa vào FinBERT |
| `source` | `string` | `STRING` | Bắt buộc; chữ thường (VD: `"coindesk"`) | Nguồn phát hành tin |
| `sentiment_score` | `number` | `DOUBLE` | Bắt buộc; trong `[-1.0, 1.0]`, làm tròn 4 số lẻ | $P(\text{positive}) - P(\text{negative})$ từ FinBERT |
| `sentiment_label` | `string` | `STRING` | `"POSITIVE"`, `"NEGATIVE"`, hoặc `"NEUTRAL"` | Nhãn có xác suất cao nhất |

**Mẫu JSON chuẩn (`key = "BTC/USD"`):**
```json
{
  "news_id": "alpaca_98123_BTC",
  "symbol": "BTC/USD",
  "ts": 1797579000000,
  "headline": "Bitcoin ETF sees record inflows as institutional demand climbs",
  "source": "coindesk",
  "sentiment_score": 0.8921,
  "sentiment_label": "POSITIVE"
}
```

---

### Topic 3: `trading-signals`
* **Chiều dữ liệu:** Apache Flink SQL (`flink_job.sql`) $\rightarrow$ Redpanda $\rightarrow$ FastAPI $\rightarrow$ Streamlit Dashboard.

| Tên trường | Kiểu JSON | Kiểu Flink SQL | Ràng buộc / Miền giá trị | Mô tả |
| :--- | :--- | :--- | :--- | :--- |
| `symbol` | `string` | `STRING` | Bắt buộc; 1 trong 5 mã chuẩn | Mã cặp tiền mã hóa |
| `signal_time` | `string` | `TIMESTAMP_LTZ(3)` | Bắt buộc; chuỗi **ISO-8601 UTC** (`...Z`) | Thời điểm phát sinh tín hiệu |
| `close_price` | `number` | `DOUBLE` | Làm tròn 4 chữ số thập phân | Giá đóng cửa tại thời điểm xét |
| `sma_20` | `number` | `DOUBLE` | Làm tròn 4 chữ số thập phân | Trung bình trượt 20 nến gần nhất |
| `rsi_14` | `number` | `DOUBLE` | Trong `[0.0, 100.0]`, làm tròn 2 chữ số | Cutler's RSI 14 nến gần nhất |
| `avg_sentiment` | `number` | `DOUBLE` | Trong `[-1.0, 1.0]`, mặc định `0.0` nếu chưa có tin | Trung bình cảm xúc 6 giờ gần nhất |
| `signal` | `string` | `STRING` | , `"BUY"`, `"HOLD"`, `"SELL"` | Tín hiệu hành động cuối cùng |

**Mẫu JSON chuẩn (`key = "BTC/USD"`):**
```json
{
  "symbol": "BTC/USD",
  "signal_time": "2026-12-18T07:35:00Z",
  "close_price": 95400.0,
  "sma_20": 95100.25,
  "rsi_14": 58.2,
  "avg_sentiment": 0.6415,
  "signal": "STRONG_BUY"
}
```

---

## 3. Lưu ý ghép nối để không dính lỗi vặt

* **Ép kiểu số nguyên cho `ts` trong Python:** Luôn dùng `int(timestamp_ms)` trước khi đóng JSON; nếu để `float` (ra dạng `1797579300000.0`), Flink SQL khai báo `BIGINT` có thể từ chối parse.
* **Từ khóa trùng trong Flink SQL:** Các cột `open`, `close`, `source` bắt buộc bọc dấu backtick (`` `open` ``, `` `close` ``, `` `source` ``) khi khai báo `CREATE TABLE` trong `flink_job.sql`; tên trường trong JSON vẫn giữ nguyên không đổi.
* **Đồng bộ tên cột `sma_20`:** Nếu chạy bản Flink SQL 2 tầng (`SMA-20` + `RSI-14`), giữ nguyên tên cột `sma_20` ở bảng trên để cả Flink, FastAPI và Streamlit cùng khớp một tên duy nhất.