Cài đặt thư viện ảo (nhập vào terminal)
    python -m venv .venv 
    .venv/Scripts/Activate
---
Cài các thư viện: 
    pip install -r requirements.txt
---
Truy cập vào thư mục part 3 để làm bài
    cd part3 
    
    cd là di chuyển giữa các thư mục.
    cd .. (di chuyển về thư mục trước đó.)
---

Cac buoc cài model đọc cảm xúc tài chính 
1. Vào terminal, cài thư viện
   pip install "optimum[onnxruntime]" transformers numpy
2. Tạo file build_onnx_int8.py (lỗi cài thư viện k ảnh hưởng, cài đc cái optimum là đc)

    '''python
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


Update
Trình tự chạy thử toàn bộ luồng:
Bật Docker (tại thư mục part3/):
powershell
docker compose up -d --build
Chạy 2 Producer (ở 2 terminal riêng, đã bật .venv):
powershell
python part3\pipeline\price_producer.py
python part3\pipeline\market_producer.py
Nộp job Flink SQL (tại part3/):
powershell
docker compose run --rm sql-client -f /opt/flink/ddl.sql
Sau đó mở Flink UI (http://localhost:8081) và Redpanda Console (http://localhost:8080) để xem tín hiệu chảy ra topic trading-signals.
    
