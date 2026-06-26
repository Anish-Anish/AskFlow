"""The fixes the evaluation led to, and the graders' own rules. No servers, no model."""
from types import SimpleNamespace

import pytest

from backend.core.config import get_settings
from backend.pipeline import meaning, rolling
from backend.pipeline.postgres_sql import PostgresCompiler
from backend.pipeline.spec import parse_pipeline_yaml, render_pipeline_yaml
from backend.services.model_generator import extract_yaml
from evaluation import cases
from evaluation.__main__ import interval
from evaluation.graders import same_rows
from test_narrow import TABLES, join, pipeline, top, totals, where

PARSING = SimpleNamespace(validate_yaml=lambda text: SimpleNamespace(
    valid=True, spec=parse_pipeline_yaml(text)))


def ask(question, spec):
    result = SimpleNamespace(valid=True, spec=spec)
    return rolling.as_asked(question, result, render_pipeline_yaml(spec), PARSING)


@pytest.mark.parametrize("question, minutes", [
    ("sales in the last half hour", 30), ("orders, last thirty minutes", 30),
    ("past twenty five mins", 25), ("the last quarter of an hour", 15),
    ("in the last one hour", 60), ("top three products", None), ("orders over 5000", None)])
def test_periods_as_people_say_them(question, minutes):
    assert rolling.rolling_period(question) == minutes


def test_top_n_over_a_period_is_ranked_after_adding_up():
    result, _, minutes, view = ask("top 2 regions by sales in the last 30 minutes",
                                   pipeline(join(), totals(), top(2)))
    assert minutes == 30
    assert [step.type for step in result.spec.transforms] == ["stream_join", "window_aggregation"]
    assert view["top"] == ["sales", "DESC", 2]
    assert all(check["ok"] for check in meaning.question_checks(
        "top 2 regions by sales in the last 30 minutes", result.spec, minutes, view))
    assert "The answer shows only: top 2 by sales" in meaning.describe(
        result.spec, "analytics", minutes, view)


def test_without_a_period_nothing_is_changed():
    spec = pipeline(join(), totals(), top(2))
    result, _, minutes, view = ask("top 2 regions by sales every 10 minutes", spec)
    assert (result.spec, minutes, view) == (spec, None, None)


def test_top_n_over_time_periods_is_ranked_per_period():
    build = lambda spec: PostgresCompiler(get_settings()).build(
        spec, {name: TABLES[name] for name in spec.source.table_names()}).script()
    assert "PARTITION BY window_start, window_end ORDER BY" in build(
        pipeline(join(), totals(), top(2)))
    plain = {"id": "best", "type": "top_n", "source": "pick", "order_by": "total_amount",
             "order": "DESC", "n": 2}
    script = build(pipeline(where("orders", "total_amount", "GREATER_THAN", 5), plain,
                            tables=("orders",)))
    assert "PARTITION BY window_start" not in script


def test_words_around_the_pipeline_are_dropped():
    reply = "Sure!\npipeline:\n  name: a\n\n  version: '1.0'\n### Instruction:\nmore"
    assert extract_yaml(reply) == "pipeline:\n  name: a\n\n  version: '1.0'"
    assert extract_yaml("I cannot help.") == "I cannot help."


def test_answers_are_compared_as_rows_not_as_text():
    wanted = [(1, 10.0), (2, 20.0)]
    assert same_rows(wanted, [("x", 20, 2), ("y", 10, 1)])       # order, extra column
    assert not same_rows(wanted, [(1, 10.0)])
    assert not same_rows(wanted, [(1, 20.0), (2, 10.0)])         # right values, wrong pairs


def test_a_small_score_has_a_wide_range():
    low, high = interval(34, 34)
    assert 0.89 < low < 0.91 and high == 1.0


def test_every_case_can_be_broken_on_purpose():
    golden, _ = cases.load()
    for case in (c for c in golden if not c.get("refuse")):
        good = cases.pipeline_yaml(case)
        broken = list(cases.mutants(case))
        assert len(broken) >= 5 and all(reply != good for _, reply in broken), case["id"]
