import json
import numpy as np
import onnxruntime as ort
from transformers import AutoTokenizer

MODEL_DIR = "models/finbert_int8"

tokenizer = AutoTokenizer.from_pretrained(MODEL_DIR)
with open(f"{MODEL_DIR}/config.json", "r", encoding="utf-8") as f:
    id2label = {int(k): v.lower() for k, v in json.load(f)["id2label"].items()}

session = ort.InferenceSession(
    f"{MODEL_DIR}/model_quantized.onnx",
    providers=["CPUExecutionProvider"],
)
valid_inputs = {inp.name for inp in session.get_inputs()}


def analyze_sentiment(text: str) -> dict:
    encoded = tokenizer(text, return_tensors="np", truncation=True, max_length=128)
    # Ép kiểu int64 bắt buộc để không lỗi trên Windows
    ort_inputs = {k: v.astype(np.int64) for k, v in encoded.items() if k in valid_inputs}

    logits = session.run(None, ort_inputs)[0][0]
    exp = np.exp(logits - np.max(logits))
    probs = exp / exp.sum()
    scores = {id2label[i]: float(probs[i]) for i in range(len(probs))}

    compound = round(scores.get("positive", 0.0) - scores.get("negative", 0.0), 4)
    label = max(scores, key=scores.get).upper()
    return {"sentiment_score": compound, "sentiment_label": label}


if __name__ == "__main__":
    samples = [
        "Fed cut interest rates",
        "Bitcoin ETF sees record inflows as inflation cools",
        "Major crypto exchange suffers $120M hack, withdrawals halted",
    ]
    for s in samples:
        print(s, "->", analyze_sentiment(s))
