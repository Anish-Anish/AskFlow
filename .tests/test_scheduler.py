"""
The scheduler against a real Postgres: what gets written, when alerts go out, and the
harder pipeline shapes. Skipped unless TEST_POSTGRES_PORT names a throwaway server (user
and password "megastore"), in which it makes and drops two schemas of its own.

    TEST_POSTGRES_PORT=5439 pytest .tests/test_scheduler.py
"""
import os
import threading
import time
from concurrent.futures import wait

import pytest
from sqlalchemy import create_engine, text

from backend.core.config import get_settings
from backend.core.database import (
    ScheduledPipeline, SentAlert, initialise_database, session_scope)
from backend.services.scheduler import Scheduler
from backend.services.stack_clients import PostgresSchemaReader, ResultsStore, StoreWriter

pytestmark = pytest.mark.skipif(not os.environ.get("TEST_POSTGRES_PORT"),
                                reason="needs a throwaway Postgres (TEST_POSTGRES_PORT)")


class FakeSlack:
    def __init__(self):
        self.sent, self.works = [], True

    def post_to_webhook(self, url, message):
        if self.works:
            self.sent.append(message)
        return self.works


@pytest.fixture
def world(monkeypatch):
    initialise_database()
    with session_scope() as session:          # earlier tests' pipelines are not this one's
        session.query(ScheduledPipeline).delete()
        session.query(SentAlert).delete()
    monkeypatch.setattr("backend.services.alerts.time.sleep", lambda seconds: None)
    settings = get_settings().model_copy(update={
        "postgres_port": int(os.environ["TEST_POSTGRES_PORT"]), "postgres_schema": "t_store",
        "results_schema": "t_answers", "late_data_seconds": 0, "alerts_enabled": True,
        "slack_webhook_url": "https://hooks.slack.com/services/test"})
    engine = create_engine(settings.postgres_url)

    def sql(statement):
        with engine.begin() as connection:
            result = connection.execute(text(statement))
            return [tuple(row) for row in result] if result.returns_rows else []

    sql("DROP SCHEMA IF EXISTS t_store CASCADE; DROP SCHEMA IF EXISTS t_answers CASCADE")
    sql("CREATE SCHEMA t_store")
    sql("CREATE TABLE t_store.stock (stock_id int PRIMARY KEY, shop int, quantity int, "
        "status text, updated_at timestamp DEFAULT LOCALTIMESTAMP)")
    sql("CREATE TABLE t_store.refunds (refund_id int PRIMARY KEY, stock_id int, "
        "created_at timestamp DEFAULT LOCALTIMESTAMP)")
    slack = FakeSlack()
    scheduler = Scheduler(settings, PostgresSchemaReader(settings), ResultsStore(settings),
                          StoreWriter(settings), slack)
    yield scheduler, sql, slack
    sql("DROP SCHEMA IF EXISTS t_store CASCADE; DROP SCHEMA IF EXISTS t_answers CASCADE")


def pipeline(transforms, sink, tables=("stock",)):
    keys = {"stock": "stock_id", "refunds": "refund_id"}
    listed = "".join(f"\n      - {{table: {t}, primary_key: {keys[t]}}}" for t in tables)
    return (f"pipeline:\n  name: test_pipeline\n  source:\n    type: postgres\n"
            f"    connection: c\n    tables:{listed}\n"
            f"  transforms:\n{transforms}\n  sink:\n{sink}\n")


def run(scheduler, yaml_text, request_id=None):
    schedule_id = scheduler.register(request_id or f"req_{time.monotonic_ns()}", "test", yaml_text)
    status = scheduler.run_once(schedule_id)
    assert not status["last_error"], status["last_error"]
    return schedule_id


def results(table):
    return f"    - {{id: out, type: results_table, source: {table}, table: out, write_mode: APPEND}}"


def alert(source, message="${stock_id}"):
    return (f'    - {{id: tell, type: slack, source: {source}, channel: "#x", '
            f'webhook_url: "https://hooks.slack.com/services/test", message_template: "{message}"}}')


LOW = """    - id: low
      type: filter
      source: stock
      conditions: [{field: quantity, operator: LESS_THAN, value: 5}]"""

HOURLY = """    - id: hourly
      type: window_aggregation
      source: stock
      window: {type: TUMBLING, size: 1, unit: HOURS, watermark_field: updated_at}
      group_by: [shop]
      aggregations: [{alias: total, function: SUM, field: quantity}]"""

# three hours ago, on the hour, so that rows never fall across a period boundary by chance
PAST = "date_trunc('hour', LOCALTIMESTAMP) - interval '3 hours'"


def add(sql, stock_id, quantity, at="LOCALTIMESTAMP", shop=1, status="ok"):
    sql(f"INSERT INTO t_store.stock VALUES ({stock_id}, {shop}, {quantity}, '{status}', {at})")


def test_running_again_writes_nothing_twice_and_follows_changes(world):
    scheduler, sql, _ = world
    add(sql, 1, 10, PAST)
    add(sql, 2, 5, PAST)
    add(sql, 3, 7, PAST, shop=2)
    schedule_id = run(scheduler, pipeline(HOURLY, results("hourly")))
    rows = "SELECT shop, total FROM t_answers.out ORDER BY shop, window_start"
    assert sql(rows) == [(1, 15), (2, 7)]
    assert scheduler.status(schedule_id)["rows_written"] == 2

    status = scheduler.run_once(schedule_id)
    assert (status["rows_written"], status["rows_deleted"], status["rows_total"]) == (0, 0, 2)
    assert sql(rows) == [(1, 15), (2, 7)]

    sql("UPDATE t_store.stock SET quantity = 6 WHERE stock_id = 2")
    assert scheduler.run_once(schedule_id)["rows_written"] == 1
    sql("DELETE FROM t_store.stock WHERE shop = 2")
    assert scheduler.run_once(schedule_id)["rows_deleted"] == 1
    assert sql(rows) == [(1, 16)]


def test_an_alert_is_sent_when_a_row_starts_matching_and_again_only_after_it_stops(world):
    scheduler, sql, slack = world
    add(sql, 1, 2)
    schedule_id = run(scheduler, pipeline(LOW, alert("low", "${stock_id} has ${quantity}")))
    scheduler.run_once(schedule_id)
    assert slack.sent == ["1 has 2"]

    sql("UPDATE t_store.stock SET quantity = 1")          # still low: not again
    scheduler.run_once(schedule_id)
    sql("UPDATE t_store.stock SET quantity = 50")
    scheduler.run_once(schedule_id)
    sql("UPDATE t_store.stock SET quantity = 3")
    scheduler.run_once(schedule_id)
    assert slack.sent == ["1 has 2", "1 has 3"]
    assert scheduler.status(schedule_id)["alerts_sent"] == 2


def test_an_alert_slack_refused_is_tried_again(world):
    scheduler, sql, slack = world
    add(sql, 1, 2)
    slack.works = False
    schedule_id = run(scheduler, pipeline(LOW, alert("low")))
    slack.works = True
    scheduler.run_once(schedule_id)
    assert slack.sent == ["1"]


def test_a_low_total_waits_for_its_period_and_old_periods_are_not_announced(world):
    scheduler, sql, slack = world
    few = HOURLY + """
    - id: few
      type: filter
      source: hourly
      conditions: [{field: total, operator: LESS_THAN, value: 100}]"""
    add(sql, 1, 1, PAST)                    # ended before deployment: history, not news
    add(sql, 2, 1)                          # this hour is still running
    schedule_id = run(scheduler, pipeline(few, alert("few", "${total}")))
    assert slack.sent == []

    # as if it had been deployed before the old period: that period has ended, so it is told
    with session_scope() as session:
        session.get(ScheduledPipeline, schedule_id).alerts_since = "2000-01-01 00:00:00"
    scheduler.run_once(schedule_id)
    assert slack.sent == ["1"]


def test_a_high_total_alerts_while_its_period_is_running(world):
    scheduler, sql, slack = world
    many = HOURLY + """
    - id: many
      type: filter
      source: hourly
      conditions: [{field: total, operator: GREATER_THAN, value: 100}]"""
    add(sql, 1, 200)
    run(scheduler, pipeline(many, alert("many", "${total}")))
    assert slack.sent == ["200"]


def test_session_windows_group_rows_by_the_gaps_between_them(world):
    scheduler, sql, _ = world
    for stock_id, minute in ((1, 0), (2, 4), (3, 9), (4, 30), (5, 33)):
        add(sql, stock_id, 1, f"{PAST} + interval '{minute} minutes'")
    sessions = """    - id: visits
      type: window_aggregation
      source: stock
      window: {type: SESSION, gap: 5, unit: MINUTES, watermark_field: updated_at}
      group_by: [shop]
      aggregations: [{alias: total, function: COUNT, field: stock_id}]"""
    run(scheduler, pipeline(sessions, results("visits")))
    assert sql("SELECT total, extract(epoch FROM window_end - window_start)::int "
               "FROM t_answers.out ORDER BY window_start") == [(3, 14 * 60), (2, 8 * 60)]


def test_sliding_windows_overlap(world):
    scheduler, sql, _ = world
    add(sql, 1, 1, f"{PAST} + interval '1 minute'")
    add(sql, 2, 1, f"{PAST} + interval '7 minutes'")
    sliding = """    - id: moving
      type: window_aggregation
      source: stock
      window: {type: SLIDING, size: 10, slide: 5, unit: MINUTES, watermark_field: updated_at}
      group_by: []
      aggregations: [{alias: total, function: COUNT, field: stock_id}]"""
    run(scheduler, pipeline(sliding, results("moving")))
    assert [total for (total,) in
            sql("SELECT total FROM t_answers.out ORDER BY window_start")] == [1, 2, 1]


def test_no_match_within_a_time_limit_is_decided_only_after_it(world):
    scheduler, sql, slack = world
    add(sql, 1, 1, "LOCALTIMESTAMP - interval '2 hours'")     # no refund came in time
    add(sql, 2, 1, "LOCALTIMESTAMP - interval '2 hours'")     # refunded in time
    add(sql, 3, 1)                                            # there is still time
    sql("INSERT INTO t_store.refunds VALUES (1, 2, LOCALTIMESTAMP - interval '110 minutes')")
    missing = """    - id: unrefunded
      type: anti_join
      left: stock
      right: refunds
      join_key: {left: stock_id, right: stock_id}
      time_constraint: {left_field: updated_at, right_field: created_at, window_minutes: 60}"""
    run(scheduler, pipeline(missing, alert("unrefunded"), ("stock", "refunds")))
    assert slack.sent == ["1"]


def test_deduplication_keeps_the_first_of_each_burst(world):
    scheduler, sql, _ = world
    for stock_id, minute in ((1, 0), (2, 2), (3, 40)):
        add(sql, stock_id, 1, f"{PAST} + interval '{minute} minutes'")
    first = """    - id: first
      type: deduplication
      source: stock
      key: [shop]
      window: {type: SESSION, gap: 5, unit: MINUTES}"""
    run(scheduler, pipeline(first, results("first")))
    assert sql("SELECT stock_id FROM t_answers.out ORDER BY stock_id") == [(1,), (3,)]


def test_a_write_into_the_store_happens_once_per_new_row(world):
    scheduler, sql, _ = world
    add(sql, 1, 0)
    add(sql, 2, 9)
    sink = ("    - {id: mark, type: postgres_write, source: low, table: stock, write_mode: UPDATE,\n"
            "       match_key: stock_id, fields_mapping: {stock_id: stock_id, status: \"'EMPTY'\"}}")
    schedule_id = run(scheduler, pipeline(LOW, sink))
    assert sql("SELECT status FROM t_store.stock ORDER BY stock_id") == [("EMPTY",), ("ok",)]
    sql("UPDATE t_store.stock SET status = 'ok'")          # someone else changes it back
    scheduler.run_once(schedule_id)
    assert sql("SELECT status FROM t_store.stock WHERE stock_id = 1") == [("ok",)]


def test_a_condition_given_as_a_right_hand_side_only(world):
    scheduler, sql, _ = world
    add(sql, 1, 1, "LOCALTIMESTAMP - interval '40 days'")
    add(sql, 2, 1)
    old = """    - id: old
      type: filter
      source: stock
      conditions:
        - {field: updated_at, operator: LESS_THAN, expression: "CURRENT_TIMESTAMP - INTERVAL 30 DAYS"}"""
    run(scheduler, pipeline(old, results("old")))
    assert sql("SELECT stock_id FROM t_answers.out") == [(1,)]


def test_a_failing_pipeline_is_reported_and_no_longer_shown_as_running(world):
    scheduler, sql, _ = world
    add(sql, 1, 1)
    schedule_id = run(scheduler, pipeline(LOW, results("low")))
    assert scheduler.running(schedule_id) is True
    sql("ALTER TABLE t_store.stock RENAME COLUMN quantity TO amount")
    for _ in range(3):
        status = scheduler.run_once(schedule_id)
    assert "quantity" in status["last_error"] and status["failures"] == 3
    assert scheduler.running(schedule_id) is False
    assert sql("SELECT count(*) FROM t_answers.out") == [(1,)]      # the last good rows stay


def test_only_due_pipelines_run_and_a_stopped_one_never(world):
    scheduler, sql, slack = world
    add(sql, 1, 1)
    schedule_id = scheduler.register("req_due", "test", pipeline(LOW, alert("low")))
    wait(scheduler.run_due())
    wait(scheduler.run_due())                               # not due again yet
    assert scheduler.status(schedule_id)["runs"] == 1
    scheduler.unregister(schedule_id)
    scheduler.run_once(schedule_id)
    assert scheduler.status(schedule_id)["runs"] == 1 and slack.sent == ["1"]


def test_a_pipeline_busy_sending_alerts_does_not_hold_up_the_others(world):
    scheduler, sql, slack = world
    add(sql, 1, 1)
    release = threading.Event()
    slack.post_to_webhook = lambda url, message: release.wait(10)       # Slack is slow
    slow = scheduler.register("req_slow", "slow", pipeline(LOW, alert("low")))
    quick = scheduler.register("req_quick", "quick", pipeline(LOW, results("low")))
    first, second = scheduler.run_due()
    deadline = time.time() + 5
    while not scheduler.status(quick)["runs"] and time.time() < deadline:
        time.sleep(0.02)
    assert scheduler.status(quick)["runs"] == 1 and scheduler.status(slow)["runs"] == 0
    assert scheduler.run_due() == []                        # the slow one is not started twice
    release.set()
    wait([first, second])
    assert scheduler.status(slow)["runs"] == 1


def test_a_long_history_keeps_the_newest_rows_instead_of_failing(world):
    scheduler, sql, _ = world
    for stock_id in range(1, 6):
        add(sql, stock_id, 1, f"{PAST} + interval '{stock_id} minutes'")
    scheduler._settings.max_result_rows = 3
    run(scheduler, pipeline(LOW, results("low")))
    assert sql("SELECT stock_id FROM t_answers.out ORDER BY stock_id") == [(3,), (4,), (5,)]


@pytest.mark.parametrize("expression", [
    "(SELECT rolpassword FROM pg_authid LIMIT 1)", "pg_sleep(100)",
    "quantity); DELETE FROM t_store.stock; --", "set_config('a.b', 'c', false)",
])
def test_an_expression_may_not_reach_beyond_its_row(world, expression):
    scheduler, sql, _ = world
    add(sql, 1, 1)
    mapped = ("    - id: odd\n      type: map\n      source: stock\n"
              f"      computed_fields: [{{alias: x, expression: \"{expression}\"}}]")
    schedule_id = scheduler.register("req_bad", "test", pipeline(mapped, results("odd")))
    assert "not allowed" in scheduler.run_once(schedule_id)["last_error"]
    assert sql("SELECT count(*) FROM t_store.stock") == [(1,)]
