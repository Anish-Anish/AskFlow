"""
End-to-end smoke test: question -> generated pipeline -> review -> approve -> live.

No servers are needed. Postgres, the fine-tuned model and the MCP tools are replaced
with stubs, and the studio database is a temporary SQLite file, so this test checks the
wiring between the routers, the agents, the validator and the SQL compiler.

    python -m pytest .tests
"""
import asyncio
import json
import os
import sys
import tempfile
import time
from collections import defaultdict
from pathlib import Path

import pytest

os.environ["STUDIO_DB_URL"] = f"sqlite:///{tempfile.mktemp(suffix='.db')}"
os.environ["ALERTS_ENABLED"] = "false"        # tests never post to Slack
os.environ["SCHEDULER_ENABLED"] = "false"

from backend.core import dependencies                          # noqa: E402
from backend.core.database import (  # noqa: E402
    PipelineRequest, initialise_database, recover_interrupted_requests, session_scope)
from backend.main import app                                   # noqa: E402
from backend.pipeline.spec import parse_pipeline_yaml          # noqa: E402
from backend.api.routes import business as business_routes     # noqa: E402
from backend.services.model_generator import (  # noqa: E402
    GeneratedPipeline, ModelGenerator, to_current_names)
from backend.services import notices                             # noqa: E402
from backend.services.stack_clients import (  # noqa: E402
    PostgresColumn, PostgresTable, SlackClient, StackError)

QUESTION = "Alert me when inventory falls below 5 units in any warehouse"

PIPELINE_YAML = """pipeline:
  name: low_inventory_alert
  version: "1.0"
  source:
    type: postgres
    connection: megastore_primary
    tables:
      - table: inventory
        primary_key: inventory_id
  transforms:
    - id: filter_low_stock
      type: filter
      source: inventory
      conditions:
        - field: quantity_on_hand
          operator: LESS_THAN
          value: 5
    - id: hourly_totals
      type: window_aggregation
      source: filter_low_stock
      window:
        type: TUMBLING
        size: 1
        unit: HOURS
        watermark_field: updated_at
      group_by:
        - warehouse_id
      aggregations:
        - alias: low_stock_skus
          function: COUNT
          field: product_id
  sink:
    - id: low_stock_results
      type: results_table
      source: hourly_totals
      schema: ANALYTICS
      table: HOURLY_LOW_STOCK
      write_mode: APPEND
"""

INVENTORY_TABLE = PostgresTable(name="inventory", columns=[
    PostgresColumn(name="inventory_id", data_type="bigint", is_primary_key=True),
    PostgresColumn(name="product_id", data_type="bigint"),
    PostgresColumn(name="warehouse_id", data_type="bigint"),
    PostgresColumn(name="quantity_on_hand", data_type="integer"),
    PostgresColumn(name="updated_at", data_type="timestamp without time zone"),
])

MCP_RESULTS = {
    "list_postgres_tables": ["inventory", "products", "warehouses"],
    "commit_pipeline_yaml": {"commit_sha": "a3f9c12deadbeef", "short_sha": "a3f9c12",
                             "path": "pipelines/low_inventory_alert.yaml"},
    "register_pipeline": {"schedule_id": "sch_9f2c4a1b8e7d", "interval_seconds": 10.0},
    "ensure_result_tables": ["analytics.hourly_low_stock"],
    "send_slack_message": True,
}

#: (tool name, arguments) for every MCP call a test makes, in order.
MCP_CALLS = []
#: (audience, message) for every Slack notice the server sends by itself.
NOTICES = []


@pytest.fixture(autouse=True)
def stub_every_external_system(monkeypatch):
    """Replace Postgres, the model and the MCP tools with predictable stubs."""
    initialise_database()
    with session_scope() as session:          # each test starts with no requests
        session.query(PipelineRequest).delete()

    monkeypatch.setattr(dependencies.postgres_schema, "describe_tables",
                        lambda names: {"inventory": INVENTORY_TABLE} if "inventory" in names else {})
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: GeneratedPipeline(
                            yaml_text=PIPELINE_YAML, model_name="stub-model",
                            generation_time_ms=1234))

    def fake_query_types(sql):              # what Postgres would say about the columns
        kinds = defaultdict(lambda: "bigint")
        kinds["window_start"] = kinds["window_end"] = "timestamp without time zone"
        return kinds

    monkeypatch.setattr(dependencies.postgres_schema, "query_types", fake_query_types)

    async def fake_call_tool(tool_name, **arguments):
        MCP_CALLS.append((tool_name, arguments))
        return MCP_RESULTS[tool_name]

    MCP_CALLS.clear()
    NOTICES.clear()
    monkeypatch.setattr(notices, "send", lambda audience, text: NOTICES.append((audience, text)))
    monkeypatch.setattr(dependencies.scheduler, "running", lambda schedule_id: True)
    monkeypatch.setattr(dependencies.toolbox, "call_tool", fake_call_tool)
    # Drive the background work from the test instead of letting it run detached.
    monkeypatch.setattr(business_routes, "start_background_work",
                        lambda coroutine: coroutine.close())


@pytest.fixture
def client():
    with app.test_client() as test_client:
        yield test_client


def test_question_becomes_a_live_pipeline(client):
    # 1. a business user asks a question
    response = client.post("/api/v1/pipelines/ask", json={"question": QUESTION,
                                                          "requested_by": "Priya"})
    assert response.status_code == 200
    request_id = response.get_json()["request_id"]

    # 2. the authoring agent generates and validates the pipeline
    asyncio.run(business_routes.build_pipeline_for_request(request_id))

    status = client.get(f"/api/v1/pipelines/{request_id}/status").get_json()
    assert status["status"] == "pending_review", status
    assert [step["state"] for step in status["journey_steps"]][:3] == ["done", "done", "active"]

    # 3. it reaches the engineer's queue with the compiled SQL attached
    queue = client.get("/api/v1/review/queue").get_json()
    assert queue["total_pending"] == 1
    assert queue["queue"][0]["request_id"] == request_id

    detail = client.get(f"/api/v1/review/{request_id}").get_json()
    assert detail["pipeline_name"] == "low_inventory_alert"
    assert detail["source_tables"] == ["inventory"]
    sql = detail["pipeline_sql"]
    assert 'FROM public."inventory"' in sql and "date_bin(INTERVAL '3600 seconds'" in sql
    assert 'GROUP BY __start, "warehouse_id"' in sql
    assert "rows of analytics.hourly_low_stock are replaced" in sql
    assert detail["sink_targets"] == ["analytics.hourly_low_stock"]
    assert detail["validation_errors"] == []

    # 4. the engineer approves; every deployment step is streamed back
    approval = client.post(f"/api/v1/review/{request_id}/approve",
                           json={"approved_by": "Arjun"})
    assert approval.status_code == 200
    steps = [json.loads(line[5:]) for line in approval.text.splitlines()
             if line.startswith("data:")]
    assert [step["name"] for step in steps] == [
        "commit_to_github", "create_result_table", "start_schedule", "notify_requester",
        "finished"]
    assert all(step["status"] == "done" for step in steps)

    # the table is created, with the columns the query returns, before it is scheduled
    called = [name for name, _ in MCP_CALLS]
    assert called.index("ensure_result_tables") < called.index("register_pipeline")
    assert dict(MCP_CALLS)["ensure_result_tables"]["tables"] == [{
        "table": "hourly_low_stock",
        "columns": {"window_start": "timestamp without time zone",
                    "window_end": "timestamp without time zone",
                    "warehouse_id": "bigint", "low_stock_skus": "bigint"}}]

    # 5. the pipeline is live, with the ids the deployment produced
    final = client.get(f"/api/v1/pipelines/{request_id}/status").get_json()
    assert final["status"] == "live"
    assert final["schedule_id"] == "sch_9f2c4a1b8e7d"
    assert all(step["state"] == "done" for step in final["journey_steps"])


def test_the_models_functions_are_said_the_postgres_way():
    from backend.pipeline.postgres_sql import postgres_expression

    for written in ("DATEDIFF(contract_end_date, CURRENT_DATE)",
                    "DATEDIFF(DAY, CURRENT_DATE, contract_end_date)"):
        assert postgres_expression(written) == (
            "TRUNC(EXTRACT(EPOCH FROM (CAST(contract_end_date AS TIMESTAMP) - "
            "CAST(CURRENT_DATE AS TIMESTAMP))) / 86400)")


def in_the_models_words():
    """The trained model learned a few older names."""
    return (PIPELINE_YAML.replace("type: postgres\n", "type: postgres_cdc\n")
            .replace("        primary_key: inventory_id\n",
                     "        primary_key: inventory_id\n        capture_mode: cdc_only\n"
                     "    events_topic: megastore.events\n")
            .replace("id: low_stock_results", "id: snowflake_low_stock")
            .replace("      type: results_table\n",
                     "      type: snowflake\n      connection: megastore_snowflake\n"
                     "      database: MEGASTORE_DW\n"))


def test_model_output_is_renamed_as_it_arrives():
    renamed = to_current_names(in_the_models_words())

    assert renamed == PIPELINE_YAML.replace("low_stock_results", "results_low_stock").strip()


def test_a_retry_shows_the_model_its_own_words(monkeypatch):
    asked = []
    generator = ModelGenerator(dependencies.settings)
    monkeypatch.setattr(generator, "model_name", lambda: "stub")
    monkeypatch.setattr(generator, "_send",
                        lambda text: asked.append(text) or (in_the_models_words(), None))

    first = generator.generate("low stock")
    generator.correct("low stock", first.raw_text, ["table 'x' does not exist"],
                      {"inventory": INVENTORY_TABLE})

    assert "type: postgres_cdc" not in first.yaml_text
    assert "type: postgres_cdc" in asked[1] and "table 'x' does not exist" in asked[1]


def test_the_stand_in_is_never_shown_as_the_trained_model(monkeypatch):
    generator = ModelGenerator(dependencies.settings)
    names = {}
    for loaded in ("fine-tuned", "stand-in", "base", None):
        monkeypatch.setattr(generator, "server_model", lambda loaded=loaded: loaded)
        names[loaded] = generator.model_name()

    assert names["fine-tuned"] == dependencies.settings.model_name
    assert names["stand-in"].startswith("Stand-in") and names["base"].startswith("Base")
    assert names[None] is None


def test_result_tables_from_different_model_schemas_stay_apart():
    """The model groups tables under MARKETING, SALES, …; here they share one schema."""
    spec = parse_pipeline_yaml(PIPELINE_YAML.replace("schema: ANALYTICS", "schema: MARKETING")
                               .replace("write_mode: APPEND",
                                        "write_mode: UPSERT\n      upsert_key: warehouse_id"))
    built = dependencies.sql_builder.build(spec, {"inventory": INVENTORY_TABLE})

    assert built.result_table == "analytics.marketing_hourly_low_stock"
    # one row per warehouse per hour: the key keeps the hour, so history is not overwritten
    [query] = built.queries
    assert (query.key_count, query.one_row_per_key) == (2, False)
    assert '"window_start" AS __key0, "warehouse_id" AS __key1' in query.sql


def test_table_name_that_postgres_cannot_take_is_rejected():
    spec = parse_pipeline_yaml(PIPELINE_YAML.replace("table: HOURLY_LOW_STOCK",
                                                     'table: "low stock; drop table x"'))
    with pytest.raises(ValueError, match="not a valid Postgres name"):
        dependencies.sql_builder.build(spec, {"inventory": INVENTORY_TABLE})


def test_invalid_pipeline_is_sent_back_instead_of_deployed(client, monkeypatch):
    """A pipeline referencing a table that does not exist must never reach review."""
    broken_yaml = PIPELINE_YAML.replace("table: inventory", "table: stock_levels")
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: GeneratedPipeline(yaml_text=broken_yaml,
                                                           model_name="stub", generation_time_ms=1))
    monkeypatch.setattr(dependencies.model_generator, "correct",
                        lambda **kwargs: GeneratedPipeline(yaml_text=broken_yaml,
                                                           model_name="stub", generation_time_ms=1))

    request_id = client.post("/api/v1/pipelines/ask",
                             json={"question": QUESTION}).get_json()["request_id"]
    asyncio.run(business_routes.build_pipeline_for_request(request_id))

    status = client.get(f"/api/v1/pipelines/{request_id}/status").get_json()
    assert status["status"] == "failed"
    assert client.get("/api/v1/review/queue").get_json()["total_pending"] == 0


# ── repeated questions ───────────────────────────────────────────────────────
def ask(client, question, by="Priya"):
    request_id = client.post("/api/v1/pipelines/ask",
                             json={"question": question, "requested_by": by}).get_json()["request_id"]
    asyncio.run(business_routes.build_pipeline_for_request(request_id))
    return request_id


def status(client, request_id):
    return client.get(f"/api/v1/pipelines/{request_id}/status").get_json()


def approve(client, request_id):
    return client.post(f"/api/v1/review/{request_id}/approve", json={"approved_by": "Arjun"})


def queue(client):
    return client.get("/api/v1/review/queue").get_json()["queue"]


def test_the_same_words_again_show_the_answer_without_asking_anyone(client, monkeypatch):
    first = ask(client, QUESTION)
    approve(client, first).get_data()
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: pytest.fail("the model must not be asked again"))

    again = ask(client, "  alert me when inventory falls below 5 units in any WAREHOUSE? ", by="Meena")

    assert status(client, again)["status"] == "live"
    assert status(client, again)["reused_from"] == first
    assert queue(client) == []
    library = client.get("/api/v1/pipelines/library").get_json()["answers"]
    assert [(a["request_id"], a["asked_times"]) for a in library] == [(first, 2)]


def test_other_words_for_the_same_pipeline_wait_on_one_review(client):
    first = ask(client, QUESTION)
    second = ask(client, "Which warehouses are running low, under 5 units?")

    assert [item["request_id"] for item in queue(client)] == [first]
    assert queue(client)[0]["asked_times"] == 2
    assert status(client, second)["status"] == "pending_review"

    approve(client, first).get_data()
    assert status(client, second)["status"] == "live"
    assert [name for name, _ in MCP_CALLS].count("register_pipeline") == 1


def test_a_similar_pipeline_is_shown_to_the_engineer_and_can_be_used(client, monkeypatch):
    first = ask(client, QUESTION)
    approve(client, first).get_data()
    changed = PIPELINE_YAML.replace("size: 1\n", "size: 2\n")
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: GeneratedPipeline(yaml_text=changed, model_name="stub",
                                                           generation_time_ms=1))
    second = ask(client, "Low stock per warehouse every 2 hours, below 5 units")

    detail = client.get(f"/api/v1/review/{second}").get_json()
    [similar] = detail["similar"]
    assert similar["request_id"] == first
    assert any("Every 2 hours" in line for line in similar["only_here"])
    # both would fill the same table, which would mix the numbers
    refused = approve(client, second)
    assert refused.status_code == 409 and "already filled" in refused.get_json()["detail"]

    client.post(f"/api/v1/review/{second}/use-existing", json={"existing_id": first})
    assert status(client, second)["status"] == "live"
    assert status(client, second)["reused_from"] == first


def test_the_engineer_sees_the_pipeline_in_words_with_checks(client):
    detail = client.get(f"/api/v1/review/{ask(client, QUESTION)}").get_json()

    assert "Every 1 hour for each warehouse id: count product id" in detail["summary"]
    checks = {check["text"]: check["ok"] for check in detail["question_checks"]}
    assert checks["Number 5 is used"] is True
    assert checks["The question gives no time period; the pipeline uses 1 hour"] is False
    [table] = detail["tables"]
    used = {column["name"] for column in table["columns"] if column["used"]}
    assert {"inventory_id", "quantity_on_hand", "warehouse_id", "product_id"} <= used


def test_removing_a_live_question_from_history_keeps_the_answer(client):
    first = ask(client, QUESTION)
    approve(client, first).get_data()
    client.delete(f"/api/v1/pipelines/{first}")

    assert client.get("/api/v1/pipelines/history?requested_by=Priya").get_json()["requests"] == []
    library = client.get("/api/v1/pipelines/library").get_json()["answers"]
    assert [answer["request_id"] for answer in library] == [first]


def test_stopping_a_pipeline_stops_it_for_everyone(client, monkeypatch):
    first = ask(client, QUESTION)
    approve(client, first).get_data()
    repeat = ask(client, QUESTION, by="Meena")
    cancelled = []
    monkeypatch.setattr(dependencies.scheduler, "unregister", cancelled.append)

    client.post(f"/api/v1/review/{first}/stop", json={"stopped_by": "Arjun"})

    assert cancelled == ["sch_9f2c4a1b8e7d"]
    assert status(client, first)["status"] == status(client, repeat)["status"] == "stopped"
    assert client.get("/api/v1/pipelines/library").get_json()["answers"] == []
    # asking again after a stop is a new request for the engineer
    assert [item["request_id"] for item in queue(client)] == []
    again = ask(client, QUESTION)
    assert status(client, again)["status"] == "pending_review"


def test_a_job_that_died_is_not_shown_as_live_or_reused(client, monkeypatch):
    first = ask(client, QUESTION)
    approve(client, first).get_data()
    monkeypatch.setattr(dependencies.scheduler, "running", lambda schedule_id: False)

    assert status(client, first)["running"] is False
    again = ask(client, QUESTION)
    assert status(client, again)["status"] == "pending_review"


def test_slack_tells_the_engineer_first_and_then_everyone_who_asked(client):
    first = ask(client, QUESTION)
    [(audience, message)] = NOTICES
    assert audience == "engineers"
    assert QUESTION in message and "Priya" in message and "/engineer" in message

    ask(client, "Which warehouses are running low, under 5 units?", by="Meena")
    assert len(NOTICES) == 1                    # the same pipeline: nothing new to review

    approve(client, first).get_data()
    sent = [arguments for name, arguments in MCP_CALLS if name == "send_slack_message"]
    assert [message["audience"] for message in sent] == ["business"]
    assert sent[0]["message"].startswith("Priya and Meena, your request is approved and live")
    assert "Approved by Arjun" in sent[0]["message"] and first in sent[0]["message"]

    ask(client, QUESTION, by="Ravi")            # already running: answered without a notice
    assert len(NOTICES) == 1


def test_slack_tells_the_business_user_why_a_request_came_back(client):
    request_id = ask(client, QUESTION)
    NOTICES.clear()
    client.post(f"/api/v1/review/{request_id}/reject",
                json={"rejected_by": "Arjun", "reason": "Which warehouse?"})

    [(audience, message)] = NOTICES
    assert audience == "business" and "Priya" in message and "Which warehouse?" in message


def test_slack_is_left_alone_when_it_is_not_set_up(monkeypatch):
    posted = []
    monkeypatch.setattr("backend.services.stack_clients.requests.post",
                        lambda url, **kwargs: posted.append((url, kwargs["json"]["text"]))
                        or type("Reply", (), {"status_code": 200})())
    settings = dependencies.settings
    nothing = SlackClient(settings.model_copy(update={"slack_webhook_url": ""}))
    assert nothing.tell("business", "hello") is nothing.tell("engineers", "hello") is False
    assert posted == [] and not nothing.is_set_up()

    one = SlackClient(settings.model_copy(update={"slack_webhook_url": "https://hooks/one"}))
    assert one.tell("engineers", "<!channel> & hi") is True
    assert posted == [("https://hooks/one", "&lt;!channel&gt; &amp; hi")]


def test_a_decision_can_be_made_only_once(client):
    request_id = ask(client, QUESTION)
    approve(client, request_id).get_data()

    for action, body in (("reject", {}), ("approve", {}),
                         ("use-existing", {"existing_id": request_id})):
        assert client.post(f"/api/v1/review/{request_id}/{action}", json=body).status_code == 409
    assert client.put(f"/api/v1/review/{request_id}/pipeline",
                      json={"pipeline_yaml": PIPELINE_YAML}).status_code == 409
    assert status(client, request_id)["status"] == "live"


def test_a_deployment_finishes_when_the_engineer_closes_the_page(client):
    request_id = ask(client, QUESTION)
    approve(client, request_id).close()             # the answer is never read

    for _ in range(100):
        if status(client, request_id)["status"] == "live":
            break
        time.sleep(0.05)
    assert status(client, request_id)["status"] == "live"


def test_a_restart_leaves_nothing_waiting_for_ever(client):
    building, deploying = ask(client, QUESTION), ask(client, "Something else entirely")
    with session_scope() as session:
        session.get(PipelineRequest, building).status = "generating"
        session.get(PipelineRequest, deploying).status = "deploying"

    recover_interrupted_requests()

    assert status(client, building)["status"] == "failed"
    assert "ask again" in status(client, building)["rejection_reason"]
    assert status(client, deploying)["status"] == "pending_review"


def test_the_business_user_sees_why_the_model_gave_nothing(client, monkeypatch):
    def refuse(question):
        raise StackError("model server", "it is not running")

    monkeypatch.setattr(dependencies.model_generator, "generate", refuse)
    request_id = ask(client, QUESTION)

    assert status(client, request_id)["status"] == "failed"
    assert "model server: it is not running" in status(client, request_id)["rejection_reason"]


def test_the_stand_in_answers_every_question_on_the_first_page(client):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "model_server"))
    import stand_in
    for suggestion in client.get("/api/v1/pipelines/suggestions").get_json()["suggestions"]:
        text = stand_in.pipeline_for(suggestion["question"])
        assert text and parse_pipeline_yaml(to_current_names(text)), suggestion["question"]
    assert stand_in.pipeline_for("What is the weather?") is None
    assert "value: 12" in stand_in.pipeline_for("Tell me when stock is under 12 units")


def test_optional_services_are_not_shown_as_broken(client, monkeypatch):
    monkeypatch.setattr(dependencies.settings, "github_token", "")
    services = client.get("/api/v1/platform/status").get_json()["services"]
    github = next(service for service in services if service["name"] == "GitHub")
    assert github["set_up"] is False and github["connected"] is False


ALERT_YAML_SINK = """  sink:
    - id: slack_alert
      type: slack
      source: filter_low_stock
      channel: "#stock"
      webhook_url: "${env.SLACK_WEBHOOK_OPS}"
      message_template: "Low stock in warehouse ${warehouse_id}: ${quantity_on_hand} ${env.HOME}"
"""


def alert_request(client, monkeypatch, sink_yaml=ALERT_YAML_SINK):
    alert_yaml = PIPELINE_YAML.split("  sink:")[0] + sink_yaml
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: GeneratedPipeline(yaml_text=alert_yaml, model_name="m",
                                                           generation_time_ms=1))
    return ask(client, "Alert me when stock is below 5")


def fake_slack(sent):
    return type("Slack", (), {"post_to_webhook": staticmethod(
        lambda url, text: sent.append((url, text)) or True)})()


def test_an_alert_is_sent_once_and_again_after_it_clears(client, monkeypatch):
    from backend.services.alerts import AlertSender

    monkeypatch.setenv("SLACK_WEBHOOK_OPS", "https://hooks.slack.com/services/ops")
    approve(client, alert_request(client, monkeypatch)).get_data()
    sent = []
    sender = AlertSender(dependencies.settings.model_copy(update={"alerts_enabled": True}),
                         fake_slack(sent))
    sink = parse_pipeline_yaml(PIPELINE_YAML.split("  sink:")[0] + ALERT_YAML_SINK).sink[0]
    low = {"[7]": {"inventory_id": 7, "warehouse_id": 2, "quantity_on_hand": 3}}
    topic = "sch_test:slack_alert"

    assert sender.evaluate(topic, sink, low, "low stock") == 1
    assert sender.evaluate(topic, sink, low, "low stock") == 0    # still low: not again
    sender.evaluate(topic, sink, {}, "low stock")                 # restocked
    assert sender.evaluate(topic, sink, low, "low stock") == 1
    # settings from the computer are never put into a message
    assert sent == [("https://hooks.slack.com/services/ops",
                     "Low stock in warehouse 2: 3 ${env.HOME}")] * 2


def test_one_webhook_is_enough_and_other_addresses_are_not_used(monkeypatch):
    from backend.pipeline.spec import SlackSink
    from backend.services.alerts import webhook_for

    mine = "https://hooks.slack.com/services/mine"
    settings = dependencies.settings.model_copy(update={"slack_webhook_url": mine})
    for named in ("${env.SLACK_WEBHOOK_FINANCE}", "http://example.com/steal", "${env.GITHUB_TOKEN}"):
        sink = SlackSink(id="s", source="x", channel="#a", webhook_url=named)
        assert webhook_for(sink, settings) == mine


def test_the_engineer_is_told_that_email_is_not_sent(client, monkeypatch):
    email_sink = """  sink:
    - id: mail
      type: email
      source: filter_low_stock
      to: ["buyer@example.com"]
      subject_template: "Low stock"
      body_template: "Restock"
"""
    request_id = alert_request(client, monkeypatch, email_sink)

    detail = client.get(f"/api/v1/review/{request_id}").get_json()

    assert any("only Slack" in warning for warning in detail["warnings"])


def test_only_an_alert_on_a_low_total_waits_for_the_period_to_end(client, monkeypatch):
    def alert_sql(operator):
        sinks = """    - id: few
      type: filter
      source: hourly_totals
      conditions:
        - field: low_stock_skus
          operator: %s
          value: 3
  sink:
    - id: slack_alert
      type: slack
      source: few
      channel: "#stock"
      webhook_url: "${env.SLACK_WEBHOOK_OPS}"
""" % operator
        head = PIPELINE_YAML.split("  sink:")[0]
        monkeypatch.setattr(dependencies.model_generator, "generate",
                            lambda question: GeneratedPipeline(yaml_text=head + sinks,
                                                               model_name="m",
                                                               generation_time_ms=1))
        request_id = ask(client, f"Alert me {operator} 3 low stock products in an hour")
        return client.get(f"/api/v1/review/{request_id}").get_json()["pipeline_sql"]

    assert "<= LOCALTIMESTAMP" in alert_sql("LESS_THAN")          # silent until the hour ends
    assert "<= LOCALTIMESTAMP" not in alert_sql("GREATER_THAN")   # fires as soon as it is true


def test_a_key_without_the_time_period_cannot_overwrite_newer_totals(client, monkeypatch):
    yaml_text = PIPELINE_YAML.split("  sink:")[0] + """  sink:
    - id: out
      type: results_table
      source: hourly_totals
      table: low_stock_by_warehouse
      write_mode: UPSERT
      upsert_key: [warehouse_id]
"""
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: GeneratedPipeline(yaml_text=yaml_text, model_name="m",
                                                           generation_time_ms=1))
    request_id = ask(client, "Low stock products per warehouse each hour")
    sql = client.get(f"/api/v1/review/{request_id}").get_json()["pipeline_sql"]
    assert '"window_start" AS __key0, "warehouse_id" AS __key1' in sql


def test_a_narrower_question_is_answered_by_the_running_pipeline(client, monkeypatch):
    every_hour = "Low stock per warehouse every 1 hour, below 5 units"
    first = ask(client, every_hour)
    approve(client, first).get_data()
    one_warehouse = PIPELINE_YAML.replace(
        "          value: 5\n",
        "          value: 5\n        - field: warehouse_id\n"
        "          operator: EQUALS\n          value: 3\n")
    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: GeneratedPipeline(yaml_text=one_warehouse,
                                                           model_name="stub", generation_time_ms=1))

    second = ask(client, "Low stock in warehouse 3 every 1 hour, below 5 units", by="Meena")

    assert status(client, second)["status"] == "live"
    assert status(client, second)["reused_from"] == first
    assert status(client, second)["narrowed"] == ["warehouse id is 3"]
    assert queue(client) == []
    assert [name for name, _ in MCP_CALLS].count("register_pipeline") == 1

    read = []
    monkeypatch.setattr(dependencies.results_store, "fetch_rows",
                        lambda table, limit, narrowed=None: read.append(narrowed) or
                        {"columns": ["warehouse_id", "low_stock_skus"], "rows": []})
    answer = client.get(f"/api/v1/pipelines/{second}/answer").get_json()
    assert read[0]["filters"] == [["warehouse_id", "EQUALS", 3]]
    assert answer["message"] == "Nothing matches right now: warehouse id is 3."
    client.get(f"/api/v1/pipelines/{first}/answer")
    assert read[1] is None                      # the first asker still sees everything

    monkeypatch.setattr(dependencies.model_generator, "generate",
                        lambda question: pytest.fail("the model must not be asked again"))
    third = ask(client, "low stock in warehouse 3 every 1 hour, below 5 units", by="Ravi")
    assert status(client, third)["narrowed"] == ["warehouse id is 3"]
    assert status(client, third)["reused_from"] == first


@pytest.mark.parametrize("question", [
    "Low stock per warehouse every 1 hour, below 7 units",
    "Low stock per warehouse every 1 hour, below 5 units, excluding warehouse 3",
])
def test_no_reuse_when_the_pipeline_left_part_of_the_question_out(client, question):
    first = ask(client, "Low stock per warehouse every 1 hour, below 5 units")
    approve(client, first).get_data()

    second = ask(client, question)      # the stub model writes the same pipeline again

    assert status(client, second)["status"] == "pending_review"


def test_a_reworded_top_three_reads_the_running_answer_by_its_own_column(client, monkeypatch):
    def reply(yaml_text):
        monkeypatch.setattr(dependencies.model_generator, "generate",
                            lambda question: GeneratedPipeline(yaml_text=yaml_text, model_name="m",
                                                               generation_time_ms=1))

    first = ask(client, "Low stock per warehouse below 5 units in the last 60 minutes")
    approve(client, first).get_data()
    top_three = PIPELINE_YAML.replace("low_stock_skus", "nearly_empty").replace(
        "  sink:\n", "    - id: best\n      type: top_n\n      source: hourly_totals\n"
        "      order_by: nearly_empty\n      order: DESC\n      n: 3\n  sink:\n").replace(
        "source: hourly_totals\n      schema", "source: best\n      schema")
    reply(top_three)

    second = ask(client, "Top 3 warehouses with stock below 5 units in the last 60 minutes")

    assert status(client, second)["reused_from"] == first
    with session_scope() as session:
        assert session.get(PipelineRequest, second).narrowing["top"] == ["low_stock_skus", "DESC", 3]
