"""The ten measurements, the held-out questions and the Gemini judge. No servers, no model."""
import copy
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.core.config import get_settings
from backend.pipeline.spec import parse_pipeline_yaml
from backend.services import model_generator
from backend.services.model_generator import ModelGenerator
from backend.services.stack_clients import PostgresColumn, PostgresTable
from evaluation import benchmark, fitted_data, held_out, judge, metrics

PIPELINE = """
pipeline:
  name: low_stock
  source:
    tables: [{table: inventory, primary_key: inventory_id}]
  transforms:
    - {id: low, type: filter, source: inventory,
       conditions: [{field: quantity_on_hand, operator: LESS_THAN, value: 5}]}
  sink: [{id: out, type: slack, source: low, channel: "#ops", webhook_url: x}]
"""
SPEC = parse_pipeline_yaml(PIPELINE)


def changed(change):
    spec = copy.deepcopy(SPEC)
    change(spec)
    return spec


# ── held-out questions ───────────────────────────────────────────────────────
def test_the_split_is_the_notebooks():
    training, held_back = held_out.split()
    assert (len(training), len(held_back)) == (828, 207)
    notebook = (Path(held_out.DATASET).parent.parent / "training/archive/first_run_june_2026.ipynb").read_text()
    shown = "if a shipment item has a quantity_shipped of exactly 50."
    assert shown in notebook and training[0]["instruction"].endswith(shown)


def test_no_held_out_question_is_a_near_copy_of_training():
    questions, _ = held_out.load()
    words = lambda text: set(re.findall(r"[a-z0-9]+", text.lower()))
    seen = [words(row["instruction"]) for row in held_out.split()[0]]
    assert len(questions) == 175
    assert all(len(words(q["ask"]) & s) / len(words(q["ask"]) | s) < 0.8
               for q in questions for s in seen)


# ── the measurements ─────────────────────────────────────────────────────────
@pytest.mark.parametrize("change, wrong", [
    (lambda s: setattr(s.source.tables[0], "table", "orders"), {"source tables", "primary keys"}),
    (lambda s: setattr(s.source.tables[0], "primary_key", "id"), {"primary keys"}),
    (lambda s: setattr(s.transforms[0].conditions[0], "value", 6), {"filter value"}),
    (lambda s: setattr(s.sink[0], "channel", "#all"), {"sink destination"}),
    (lambda s: setattr(s, "name", "other"), set()),
    (lambda s: setattr(s.transforms[0].conditions[0], "value", "5"), set())])
def test_a_mistake_costs_only_the_part_it_is_in(change, wrong):
    result = metrics.compare_components(SPEC, changed(change))
    assert {part for part, right in result.items() if not right} == wrong
    assert "window type and length" not in result           # neither pipeline has one


def test_a_name_alone_is_not_a_pipeline():
    """The notebook's first check accepted this."""
    assert metrics.is_yaml("pipeline:\n  name: x")
    with pytest.raises(ValueError):
        parse_pipeline_yaml("pipeline:\n  name: x")


def test_nothing_readable_scores_zero_on_every_part():
    assert not any(metrics.compare_components(SPEC, None).values())


def test_rows_count_as_the_same_answer_whatever_they_are_called():
    wanted = [(1, 1, None, "a"), (2, 1, None, "b")]
    assert metrics._same_answer(wanted, [("b", 2, 1), ("a", 1, 1)])
    assert not metrics._same_answer(wanted, [("b", 1, 1), ("a", 2, 1)])     # wrong pairs
    assert not metrics._same_answer([(1, 1), (2, 2)], [(1, 5), (2, 6)])     # one column wrong
    assert not metrics._same_answer(wanted, [])


def test_first_try_and_after_correction_are_counted_apart():
    row = {"yaml": True, "format": True, "exact": False, "sql": True, "meaning": None,
           "valid_first": False, "valid_final": True, "components": {"sink type": True},
           "seconds": 2.0, "output_tokens": 300}
    total = metrics.summarise([row, {**row, "valid_first": True, "seconds": 4.0}])
    assert (total["valid_first"], total["valid_final"]) == ([1, 2], [2, 2])
    assert total["meaning"] == [0, 0]                        # not measured is not wrong
    assert (total["seconds"], total["output_tokens"]) == (3.0, 300)


def test_the_test_rows_sit_on_both_sides_of_the_limit():
    table = PostgresTable(name="inventory", columns=[
        PostgresColumn(name="inventory_id", data_type="integer", is_primary_key=True),
        PostgresColumn(name="quantity_on_hand", data_type="integer")])
    rows = fitted_data.rows_for(SPEC, {"inventory": table}, seed=1)["inventory"]
    assert {4, 5, 6} <= {int(row["quantity_on_hand"]) for row in rows}


# ── the model server's contract ──────────────────────────────────────────────
def test_both_models_are_asked_greedily_with_the_same_settings(monkeypatch):
    sent = []

    def post(url, json, timeout):
        sent.append(json)
        return SimpleNamespace(raise_for_status=lambda: None,
                               json=lambda: {"yaml": PIPELINE, "output_tokens": 99})
    monkeypatch.setattr(model_generator.requests, "post", post)
    settings = get_settings()
    reply = ModelGenerator(settings).generate("low stock?")
    benchmark.WithExamples(settings, [{"instruction": "Q", "output": "A\n"}]).generate("low stock?")
    assert reply.output_tokens == 99
    assert sent[0] == {"query": "low stock?", "max_new_tokens": 1024, "temperature": 0.0}
    assert sent[1] == {**sent[0], "query": "Q\n\n### Response:\nA\n\n### Instruction:\nlow stock?"}


# ── the judge ────────────────────────────────────────────────────────────────
RIGHT = {"tables": True, "filters": True, "calculation": True, "output": True, "reason": ""}


def gemini(monkeypatch, *replies):
    """A judge whose HTTP replies are given: a status code, or the text Gemini writes."""
    asked, replies = [], list(replies)

    def post(url, json, timeout, headers):
        asked.append((json, headers))
        next_reply = replies.pop(0)
        if isinstance(next_reply, int):
            return SimpleNamespace(ok=False, status_code=next_reply, text="no")
        steps = [{"type": "thought"},
                 {"type": "model_output", "content": [{"type": "text", "text": next_reply}]}]
        return SimpleNamespace(ok=True, status_code=200, json=lambda: {"steps": steps})
    monkeypatch.setattr(judge.requests, "post", post)
    monkeypatch.setattr(judge.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(judge, "postgres_schema", SimpleNamespace(
        list_table_names=lambda: ["inventory", "orders"]))
    monkeypatch.setattr(judge, "validator", SimpleNamespace(describe_tables=lambda names: {}))
    settings = get_settings().model_copy(update={"gemini_api_key": "test"})
    return judge.GeminiJudge(settings), asked


def test_the_judge_gets_the_question_and_pipeline_and_no_rows(monkeypatch):
    judged, asked = gemini(monkeypatch, json.dumps(RIGHT))
    assert judged.ask("Alert when stock is below 5", PIPELINE).right
    body, headers = asked[0]
    assert "Alert when stock is below 5" in body["input"] and PIPELINE in body["input"]
    assert body["store"] is False and headers["x-goog-api-key"] == "test"
    assert "test" not in json.dumps(body["system_instruction"])


def test_one_wrong_point_makes_the_verdict_wrong(monkeypatch):
    judged, _ = gemini(monkeypatch, json.dumps({**RIGHT, "filters": False, "reason": "> 5"}))
    assert judged.ask("below 5", PIPELINE).right is False


def test_a_busy_judge_is_asked_again_and_silence_is_not_a_no(monkeypatch):
    judged, asked = gemini(monkeypatch, 429, 503, json.dumps(RIGHT), "not json")
    assert judged.ask("q", PIPELINE).right and len(asked) == 3
    assert judged.ask("q", PIPELINE) is None


def test_a_refused_key_stops_at_once(monkeypatch):
    judged, asked = gemini(monkeypatch, 403)
    with pytest.raises(judge.JudgeUnavailable):
        judged.ask("q", PIPELINE)
    assert len(asked) == 1


def test_the_judge_needs_a_key():
    with pytest.raises(judge.JudgeUnavailable, match="GEMINI_API_KEY"):
        judge.GeminiJudge(get_settings().model_copy(update={"gemini_api_key": ""}))
