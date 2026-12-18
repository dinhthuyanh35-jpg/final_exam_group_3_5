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

        '''
    
    Sau đó chạy file (với điều kiện đã cài thưu viện, đang dùng thư viện ảo, đang ở thư mục part3 (cd part3))

    Nhập terminal : python build_onnx_int8.py

Chạy file build_onnx_int8.py để tạo thư mục models/finbert_int8/ (xong có thể xóa thư mục finbert_fp32 cho nhẹ ổ):

---

# viết 1 chút về quy luật tính chỉ số cảm xúc. (trong docs)

-- chay docker
khởi động docker 
    docker compose up -d --build

    checking docker status: docker ps
    access to redpanda: http://localhost:8080
    access to flink web: http://localhost:8081

    Chạy SQL client:  docker compose run sql-client.


[[part3/datacontract.md]]y
    
