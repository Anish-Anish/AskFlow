"""
AskFlow — Fine-tuned model server.

Run this ON THE GPU WORKSPACE (the box where `python model.py` already works).
It loads the model ONCE at startup and serves a /generate endpoint, so the main
backend can call the real model over HTTP without any unsloth/threading issues.

Setup (on the workspace):
    # put this file next to model.py, i.e. in /workspace/shared/code space/Megastorepipeline/
    pip install flask                    # (unsloth/torch are already installed there)
    flask --app model_server.model_server run --host 0.0.0.0 --port 9000

Then point the backend at it:
    MODEL_SERVER_URL=http://localhost:9000   (same box)
    # or http://<workspace-public-host>:9000  (if the backend runs elsewhere)

It serves the fine-tuned adapter in training/final_model (override with MODEL_PATH=training/final_model_full for the full-dataset run). To serve the base model instead:
    MODEL_PATH=unsloth/qwen2.5-14b-instruct-unsloth-bnb-4bit flask --app ...

Test it directly:
    curl -s -X POST http://localhost:9000/generate \
      -H 'Content-Type: application/json' \
      -d '{"query":"Alert me when inventory falls below 5 units in any warehouse"}'
"""
import json
import os
import sys
from flask import Flask, jsonify, request
from pydantic import BaseModel, ValidationError

# Folder that contains training/ (defaults to this file's parent directory).
SERVER_DIR = os.path.dirname(os.path.abspath(__file__))
TRAINING_PATH = os.path.abspath(os.path.join(SERVER_DIR, "..", "training"))
MODEL_PATH = os.environ.get("MODEL_PATH") or os.path.join(TRAINING_PATH, "final_model")
# a folder with an adapter is the fine-tuned model; anything else is a plain model
IS_FINE_TUNED = os.path.isfile(os.path.join(MODEL_PATH, "adapter_config.json"))

if TRAINING_PATH not in sys.path:
    sys.path.insert(0, TRAINING_PATH)

print(f"[model_server] loading model from {MODEL_PATH} …")
from unsloth import FastLanguageModel          # noqa: E402
from safe_generate import safe_generate        # noqa: E402

model, tokenizer = FastLanguageModel.from_pretrained(MODEL_PATH, load_in_4bit=True)
model.eval()
print("[model_server] model loaded — ready to generate.")

app = Flask(__name__)


class GenRequest(BaseModel):
    query: str
    max_new_tokens: int = 1024
    temperature: float = 0.0        # 0 = greedy: the same question gives the same answer


@app.errorhandler(ValidationError)
def handle_validation_error(error: ValidationError):
    return jsonify({"detail": json.loads(error.json())}), 422


@app.get("/health")
def health():
    return jsonify({"ok": True, "model_path": MODEL_PATH,
                    "model": "fine-tuned" if IS_FINE_TUNED else "base"})


@app.post("/generate")
def generate():
    req = GenRequest.model_validate(request.get_json(silent=True) or {})
    prompt = f"### Instruction:\n{req.query}\n\n### Response:\n"
    yaml_output = safe_generate(model, tokenizer, prompt,
                                max_new_tokens=req.max_new_tokens, temperature=req.temperature)
    return jsonify({"yaml": yaml_output,
                    "output_tokens": len(tokenizer(yaml_output).input_ids)})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=9000)
