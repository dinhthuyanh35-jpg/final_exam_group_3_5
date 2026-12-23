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
