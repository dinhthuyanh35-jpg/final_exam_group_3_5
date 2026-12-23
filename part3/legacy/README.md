# Legacy — Tin tức FinBERT & tín hiệu BUY/SELL/HOLD (tạm tách khỏi luồng chính)

Phạm vi hiện tại của Part 3 là **Crypto Market Explorer** (chỉ dữ liệu giá). Các thành phần dưới đây
**không bị xóa**, chỉ được tách ra để có thể tích hợp lại sau.

| Thành phần | Vị trí | Trạng thái |
|---|---|---|
| Flink SQL cũ: SMA-20/RSI-14 + ghép cảm xúc 6 giờ + sinh tín hiệu → `trading-signals` | `legacy/ddl_signals_with_sentiment.sql` | Không chạy mặc định |
| Dashboard cũ (giá + cảm xúc + tín hiệu) | `legacy/app_dashboard_news_signals.py` | Không chạy mặc định |
| Producer tin tức + FinBERT ONNX → `market-news` | `pipeline/market_producer.py` | Giữ nguyên, không cần chạy |
| Đặt lệnh Alpaca Paper theo `trading-signals` | `pipeline/signal_handler.py` | Giữ nguyên, không cần chạy |
| Script build/test FinBERT | `buildmodels/` | Giữ nguyên |

## Sự phụ thuộc

- `signal_handler.py` chỉ đọc topic `trading-signals` → topic này chỉ có dữ liệu khi chạy `legacy/ddl_signals_with_sentiment.sql`.
- `ddl_signals_with_sentiment.sql` đọc `crypto-prices` **và** `market-news` (cảm xúc mặc định 0.0 nếu không có tin).
- Luồng mới (`ddl.sql` → `market-metrics-1m` → `app_dashboard.py` + `explorer/`) **không phụ thuộc** vào bất kỳ file nào ở trên.

## Tích hợp lại tín hiệu (khi có yêu cầu)

Có thể chạy song song với job mới (job dùng consumer group riêng):

```powershell
docker cp legacy\ddl_signals_with_sentiment.sql jobmanager:/tmp/signals.sql
docker compose run --rm --entrypoint /opt/flink/bin/sql-client.sh sql-client embedded -l /opt/sql-client/lib -f /tmp/signals.sql
```

Hoặc đơn giản: tạm thay `ddl.sql` bằng file legacy rồi `docker compose run --rm sql-client`.
Hướng mở rộng đề xuất: thêm module `explorer/signals.py` đọc `trading-signals` và một tab riêng trong dashboard,
không sửa các module hiện có.
