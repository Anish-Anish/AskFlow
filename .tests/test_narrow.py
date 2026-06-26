"""
When may a running pipeline answer a narrower question without the engineer?

Pure rules: no servers, no model. Most of these cases must be refused.
"""
import pytest

from backend.pipeline import narrow, rolling
from backend.pipeline.spec import PipelineSpec
from backend.services.stack_clients import PostgresColumn, PostgresTable, _top, _where


def table(name, **columns):
    return PostgresTable(name=name, columns=[
        PostgresColumn(name=column, data_type=kind) for column, kind in columns.items()])


TABLES = {
    "orders": table("orders", order_id="bigint", store_id="integer", total_amount="numeric",
                    status="character varying", created_at="timestamp without time zone"),
    "stores": table("stores", store_id="integer", region="character varying",
                    status="character varying"),
    "inventory": table("inventory", inventory_id="bigint", warehouse_id="integer",
                       quantity_available="integer"),
}
STORED = {"SOUTH", "NORTH", "DELIVERED"}


def spelled(column, value):
    return value.upper() if value.upper() in STORED else None


def where(source, field, operator, value, name="pick"):
    key = "values" if isinstance(value, list) else "value"
    return {"id": name, "type": "filter", "source": source,
            "conditions": [{"field": field, "operator": operator, key: value}]}


def join(left="orders", right="stores", status_from="orders"):
    return {"id": "joined", "type": "stream_join", "left": left, "right": right,
            "join_key": {"left": "store_id", "right": "store_id"},
            "output_fields": ["orders.order_id", "orders.total_amount", "orders.created_at",
                              f"{status_from}.status", "stores.region"]}


def totals(source="joined", group_by=("region",), size=10):
    return {"id": "regional", "type": "window_aggregation", "source": source,
            "window": {"type": "TUMBLING", "size": size, "unit": "MINUTES",
                       "watermark_field": "created_at"},
            "group_by": list(group_by),
            "aggregations": [{"alias": "sales", "function": "SUM", "field": "total_amount"}]}


def top(n, source="regional", order="DESC"):
    return {"id": "best", "type": "top_n", "source": source, "order_by": "sales",
            "order": order, "n": n}


def pipeline(*steps, tables=("orders", "stores"), sink_type="results_table"):
    sink = {"id": "out", "type": sink_type, "source": steps[-1]["id"]}
    if sink_type == "slack":
        sink.update(channel="#ops", webhook_url="${env.SLACK}")
    else:
        sink.update(table="regional_sales", write_mode="APPEND")
    return PipelineSpec.model_validate({
        "name": "p",
        "source": {"type": "postgres", "connection": "c", "tables": [
            {"table": name, "primary_key": TABLES[name].columns[0].name} for name in tables]},
        "transforms": list(steps), "sink": [sink]})


BY_REGION = rolling.make_rolling(pipeline(join(), totals()))     # "… in the last 30 minutes"


def ask(question, asked, running=BY_REGION):
    return narrow.narrowing(question, asked, running, TABLES, spelled)


SOUTH = pipeline(join(), where("joined", "region", "EQUALS", "South"),
                 totals("pick"))
QUESTION = "Sales by region in the South in the last 10 minutes"


@pytest.mark.parametrize("asked", [
    SOUTH,
    pipeline(join(), where("joined", "region", "EQUALS", "South"), totals("pick", group_by=())),
    pipeline(where("stores", "region", "EQUALS", "South"), join(right="pick"), totals()),
    pipeline(join(), totals(), where("regional", "region", "EQUALS", "South")),
], ids=["after the join", "as one total", "before the join", "after adding up"])
def test_one_region_is_a_row_of_the_running_answer(asked):
    period, view = ask(QUESTION, asked)

    assert period == 10
    assert view["filters"] == [["region", "EQUALS", "SOUTH"]]     # written as the data has it
    assert view["words"] == ["region is SOUTH"]


def test_a_top_three_is_cut_from_the_running_answer():
    period, view = ask("Top 3 regions by sales in the last 10 minutes",
                       pipeline(join(), totals(), top(3)))

    assert period == 10 and view["top"] == ["sales", "DESC", 3] and not view["filters"]


def test_a_limit_on_a_total_is_applied_after_adding_up():
    asked = pipeline(join(), totals(), where("regional", "sales", "GREATER_THAN", 5000))

    period, view = ask("Regions with sales over 5,000 in the last 10 minutes", asked)

    assert view["totals"] == [["sales", "GREATER_THAN", 5000]] and not view["filters"]


def test_leaving_a_region_out():
    asked = pipeline(join(), where("joined", "region", "NOT_EQUALS", "South"), totals("pick"))

    _, view = ask("Sales by region except the South in the last 10 minutes", asked)

    assert view["filters"] == [["region", "NOT_EQUALS", "SOUTH"]]


@pytest.mark.parametrize("question, asked", [
    # the model did the opposite of the question, or dropped part of it
    ("Sales by region excluding the South in the last 10 minutes", SOUTH),
    ("Sales by region in the South excluding returns in the last 10 minutes", SOUTH),
    ("Sales by region in the North in the last 10 minutes", SOUTH),
    ("Regions with sales under 5,000 in the last 10 minutes",
     pipeline(join(), totals(), where("regional", "sales", "GREATER_THAN", 5000))),
    ("Sales in the South for 5 stores in the last 10 minutes", SOUTH),
    # a value the data does not have
    ("Sales in the East in the last 10 minutes",
     pipeline(join(), where("joined", "region", "EQUALS", "East"), totals("pick"))),
    # changes the totals, so they cannot be worked out from the running ones
    ("Sales by region for orders over 500 in the last 10 minutes",
     pipeline(join(), where("joined", "total_amount", "GREATER_THAN", 500), totals("pick"))),
    ("Delivered sales by region in the last 10 minutes",
     pipeline(join(), where("joined", "status", "EQUALS", "DELIVERED"), totals("pick"))),
    # not the same period
    ("Sales by region in the South", SOUTH),
    # alerts are sent by their own job
    ("Alert me about South sales in the last 10 minutes",
     pipeline(join(), where("joined", "region", "EQUALS", "South"), totals("pick"),
              sink_type="slack")),
    # no word for which end of the list
    ("3 regions by sales in the last 10 minutes", pipeline(join(), totals(), top(3))),
    ("Top regions by sales in the last 10 minutes", pipeline(join(), totals(), top(3))),
])
def test_anything_not_certain_goes_to_the_engineer(question, asked):
    assert ask(question, asked) is None


def test_same_column_name_from_another_table_is_not_mixed_up():
    running = pipeline(join(status_from="stores"), totals(group_by=("status",)))
    asked = pipeline(where("orders", "status", "EQUALS", "DELIVERED"),
                     join(left="pick", status_from="stores"), totals(group_by=("status",)))

    assert narrow.narrowing("Delivered sales every 10 minutes", asked, running,
                            TABLES, spelled) is None


def test_either_or_conditions_are_not_taken_apart():
    step = where("joined", "region", "EQUALS", "South")
    step["conditions"].append({"field": "region", "operator": "EQUALS", "value": "North",
                               "logical_operator": "OR"})

    assert ask("South or North sales by region in the last 10 minutes",
               pipeline(join(), step, totals("pick"))) is None


def low_stock(limit, *extra):
    return pipeline(where("inventory", "quantity_available", "LESS_THAN", limit), *extra,
                    tables=("inventory",))


@pytest.mark.parametrize("limit, question, expected", [
    (10, "Which items have stock below 10?",
     [["quantity_available", "LESS_THAN", 10]]),
    (30, "Which items have stock below 30?", None),          # more than the running one keeps
])
def test_only_a_stricter_limit_can_be_applied(limit, question, expected):
    found = narrow.narrowing(question, low_stock(limit), low_stock(20), TABLES, spelled)

    assert (found and found[1]["filters"]) == expected


def test_one_warehouse_from_a_list():
    asked = pipeline(where("inventory", "quantity_available", "LESS_THAN", 20, name="low"),
                     where("low", "warehouse_id", "EQUALS", 2), tables=("inventory",))

    period, view = narrow.narrowing("Low stock below 20 in warehouse 2", asked, low_stock(20),
                                    TABLES, spelled)

    assert period is None and view["filters"] == [["warehouse_id", "EQUALS", 2]]


def test_filter_values_are_bound_not_pasted():
    params = {}
    clauses = _where([["region", "EQUALS", "x'; drop table y"], ["region", "NOT_IN", ["A"]]],
                     params)

    assert clauses == ['"region" = :f0', 'NOT ("region" = ANY(:f1))']
    assert params == {"f0": "x'; drop table y", "f1": ["A"]}
    assert _top(["sales", "DESC", 3], 50) == (' ORDER BY "sales" DESC NULLS LAST', 3)
