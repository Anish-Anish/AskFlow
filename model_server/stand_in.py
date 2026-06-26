"""
A stand-in for the fine-tuned model, for a computer without a GPU.

It is NOT the model. It answers over the same HTTP contract as model_server.py, so the app
works exactly as it does with the real one, but every pipeline is written by hand in
stand_in_answers.yaml and picked by words in the question. The numbers in the question
("30 minutes", "below 5") are filled in. A question it has no pipeline for is refused.

It also accepts Slack messages and prints them, so the whole flow can be watched without a
Slack workspace. It listens on this computer only.

    ./stack.sh model        (or everything at once: ./stack.sh demo)
"""
import html
import re
from pathlib import Path

import yaml
from flask import Flask, jsonify, request

ANSWERS = yaml.safe_load(Path(__file__).with_name("stand_in_answers.yaml").read_text())
PERIOD = re.compile(r"(\d+)[\s-]*(minute|min|hour|hr)s?\b")

app = Flask(__name__)


def pipeline_for(question: str):
    """The first hand-written pipeline whose words are all in the question, or None."""
    question = question.lower()
    found = next((answer for answer in ANSWERS
                  if all(re.search(word, question) for word in answer["words"])), None)
    if found is None:
        return None
    period = PERIOD.search(question)
    minutes = 60 if re.search(r"\bhour", question) else found.get("minutes")
    if period:
        minutes = int(period[1]) * (60 if period[2].startswith("h") else 1)
    limit = re.search(r"\b\d+\b", PERIOD.sub(" ", question))
    return (found["pipeline"].replace("<minutes>", str(minutes))
            .replace("<limit>", limit[0] if limit else str(found.get("limit"))))


@app.get("/health")
def health():
    return jsonify({"ok": True, "model": "stand-in"})


@app.post("/generate")
def generate():
    question = str((request.get_json(silent=True) or {}).get("query", "")).split("\n")[0]
    pipeline = pipeline_for(question)
    print(f"MODEL  {question}  ->  {'pipeline' if pipeline else 'refused'}", flush=True)
    if pipeline is None:
        return jsonify({"detail": "this is the stand-in, not the trained model. It only knows "
                                  "the example questions on the first page."}), 422
    return jsonify({"yaml": pipeline, "output_tokens": None})


@app.post("/slack/<channel>")
def slack(channel: str):
    text = html.unescape(str((request.get_json(silent=True) or {}).get("text", "")))
    print(f"SLACK  #{channel}: " + text.replace("\n", "\n       "), flush=True)
    return "ok"


if __name__ == "__main__":
    print("Stand-in model and Slack on http://127.0.0.1:9000. This is not the trained model.",
          flush=True)
    app.run(host="127.0.0.1", port=9000)
