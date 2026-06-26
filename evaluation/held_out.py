"""
Questions that were kept out of fine-tuning, each with the pipeline the model should write.

The model was trained from the first 1,035 examples of dataset-part1.json; the rest, and
parts 2 and 3, were not used. The notebook held back 207 of those 1,035: scikit-learn's train_test_split with
test_size=0.2 and random_state=42. numpy gives the same split. Some of those 207 are near
copies of a training question, so a question that shares 80% or more of its words with
one is left out: a model could answer it from memory.
"""
import hashlib
import json
import math
import re
from pathlib import Path

import numpy
import yaml

DATASET = Path(__file__).parent.parent / "dataset" / "dataset-part1.json"
USED_IN_TRAINING = 1035          # the examples the notebook loaded, before its split
NEAR_COPY = 0.8


def split():
    """(training examples, held-out examples), exactly as in the notebook."""
    rows = json.loads(DATASET.read_text())[:USED_IN_TRAINING]
    order = numpy.random.RandomState(42).permutation(len(rows))
    held_back = math.ceil(0.2 * len(rows))
    return [rows[i] for i in order[held_back:]], [rows[i] for i in order[:held_back]]


def _words(question: str) -> frozenset:
    return frozenset(re.findall(r"[a-z0-9]+", question.lower()))


def load():
    """([{id, ask, answer}], version). The version changes when the questions do."""
    training, held_back = split()
    seen = [_words(row["instruction"]) for row in training]
    questions = []
    for number, row in enumerate(held_back, 1):
        mine = _words(row["instruction"])
        if max(len(mine & other) / len(mine | other) for other in seen) < NEAR_COPY:
            questions.append({"id": f"held-{number:03}", "ask": row["instruction"],
                              "answer": row["output"]})
    version = hashlib.sha256(json.dumps(questions).encode()).hexdigest()[:10]
    return questions, version


def examples(count: int) -> list:
    """`count` training examples, each a different kind of pipeline, to show in a prompt."""
    chosen = {}
    for row in split()[0]:
        steps = yaml.safe_load(row["output"])["pipeline"].get("transforms") or []
        chosen.setdefault("+".join(step["type"] for step in steps), row)
        if len(chosen) == count:
            break
    return list(chosen.values())
