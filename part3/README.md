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
   Lệnh này sẽ tạo thư mục `models/finbert_int8/` *(chạy xong có thể xóa thư mục `finbert_fp32` cho nhẹ ổ)*.

---

## 5. Quy luật tính chỉ số cảm xúc

> *(TODO: viết 1 chút về quy luật tính chỉ số cảm xúc — xem trong docs)*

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
- **Chạy SQL Client:**
  ```powershell
  docker compose run sql-client
  ```
