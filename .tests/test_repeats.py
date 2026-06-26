"""
When are two pipelines "the same", so the second question needs no review?

A wrong "same" gives somebody the wrong answer, so anything that changes the rows must differ.
"""
import pytest
from test_narrow import join, pipeline, totals, where

from backend.pipeline import meaning, rolling


def same(one, other):
    return meaning.fingerprint(one) == meaning.fingerprint(other)


def counted(filtered_on):
    """Failed and paid orders per region, keeping regions with many of one of them."""
    step = totals()
    step["aggregations"] = [
        {"alias": name, "function": "COUNT_IF", "field": "order_id",
         "condition": f"status = '{name.upper()}'"} for name in ("failed", "paid")]
    return pipeline(join(), step, where("regional", filtered_on, "GREATER_THAN", 5))


def timed_by(column):
    step = totals()
    step["window"]["watermark_field"] = column
    return pipeline(join(), step)


@pytest.mark.parametrize("one, other", [
    (pipeline(join(status_from="orders"), totals(group_by=("status",))),
     pipeline(join(status_from="stores"), totals(group_by=("status",)))),
    (timed_by("created_at"), timed_by("updated_at")),
    (counted("failed"), counted("paid")),
    (pipeline(where("orders", "store_id", "IN", [1])),
     pipeline(where("orders", "store_id", "NOT_IN", [1]))),
], ids=["status of another table", "another time column", "another count", "in and not in"])
def test_a_difference_that_changes_the_rows_is_seen(one, other):
    assert not same(one, other)


def test_the_same_thing_written_differently_is_recognised():
    region = {"field": "region", "operator": "EQUALS", "value": "South"}
    amount = {"field": "total_amount", "operator": "GREATER_THAN", "value": 5}
    both = {**where("joined", "region", "EQUALS", "South"), "conditions": [region, amount]}
    renamed = totals("second")
    renamed["aggregations"][0]["alias"] = "revenue"

    one = pipeline(join(), both, totals("pick"))
    other = pipeline(join(), where("joined", "total_amount", "GREATER_THAN", 5, name="first"),
                     where("first", "region", "IN", ["South"], name="second"), renamed)

    assert same(one, other)


@pytest.mark.parametrize("function", ["SUM", "AVG"])
def test_a_top_three_uses_the_column_names_of_the_running_answer(function):
    def named(alias):
        step = totals()
        step["aggregations"][0].update(alias=alias, function=function)
        return rolling.make_rolling(pipeline(join(), step))

    running, asked = named("revenue"), named("sales")
    view = {"top": ["sales", "DESC", 3]}

    assert same(running, asked)
    assert rolling.top_in_words_of(running, asked, view)["top"] == ["revenue", "DESC", 3]
    assert rolling.top_in_words_of(running, asked, {"top": ["profit", "DESC", 3]}) is None
