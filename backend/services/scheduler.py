"""
Runs every live pipeline's Postgres query on an interval.

A pipeline is registered when it is deployed (a row in `scheduled_pipelines`, written by
the scheduler MCP server) and removed when the engineer stops it. One background thread in
the API server looks for pipelines that are due and, for each sink:

    results_table   makes the analytics table hold the query's rows (only changes written)
    slack           sends a message for every row that newly matches (services/alerts.py)
    postgres_write  writes every newly matching row into the store table, once
    anything else   not delivered

Pipelines run side by side on a few worker threads, so one that is slow, or is sending many
Slack messages, does not hold up the rest.

Because registrations are in the database, a restarted server carries on by itself. A run
that fails changes nothing and is tried again at the next interval.
"""
import logging
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Dict, List, Optional

from sqlalchemy import or_

from backend.core.config import Settings, get_settings
from backend.core.database import (
    ScheduledPipeline, SentAlert, initialise_database, session_scope,
)
from backend.pipeline.postgres_sql import PostgresCompiler, SinkQuery
from backend.pipeline.spec import PostgresWriteSink, SlackSink, parse_pipeline_yaml
from backend.services import stack_clients
from backend.services.alerts import AlertSender, act_on_new_rows
from backend.services.stack_clients import keyed_rows

logger = logging.getLogger(__name__)
FAILURES_BEFORE_STOPPED = 3       # this many runs in a row failing: no longer shown as live
WORKERS = 4                       # pipelines that can run at the same time
_STATUS_FIELDS = (
    "id", "request_id", "pipeline_name", "active", "registered_at", "last_run_at",
    "last_success_at", "duration_ms", "runs", "failures", "last_error", "rows_written",
    "rows_deleted", "rows_total", "total_rows_written", "alerts_sent")


class Scheduler:
    def __init__(self, settings: Settings, schema_reader, results_store, store_writer, slack):
        self._settings = settings
        self._reader = schema_reader
        self._results = results_store
        self._writer = store_writer
        self._alerts = AlertSender(settings, slack)
        self._compiler = PostgresCompiler(settings)
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="pipeline")
        self._busy: set = set()          # schedule ids queued or running here
        self.last_tick: Optional[float] = None

    @property
    def interval(self) -> float:
        return self._settings.poll_interval_seconds

    # ── registry ─────────────────────────────────────────────────────────────
    def register(self, request_id: str, pipeline_name: str, pipeline_yaml: str) -> str:
        """Start running a pipeline. Registering the same request again replaces it."""
        parse_pipeline_yaml(pipeline_yaml)                  # refuse what cannot be read
        with session_scope() as session:
            entry = (session.query(ScheduledPipeline)
                     .filter(ScheduledPipeline.request_id == request_id,
                             ScheduledPipeline.active.is_(True)).first())
            if entry is None:
                entry = ScheduledPipeline(id=f"sch_{uuid.uuid4().hex[:12]}",
                                          request_id=request_id, registered_at=time.time())
                session.add(entry)
            entry.pipeline_name, entry.pipeline_yaml = pipeline_name, pipeline_yaml
            entry.active, entry.claimed_at, entry.failures = True, None, 0
            return entry.id

    def unregister(self, schedule_id: Optional[str]) -> None:
        """Stop running a pipeline. Its results table keeps its last rows."""
        with session_scope() as session:
            entry = session.get(ScheduledPipeline, schedule_id or "")
            if entry is None:
                return
            entry.active = False
            (session.query(SentAlert).filter(SentAlert.topic.startswith(f"{entry.id}:"))
             .delete(synchronize_session=False))

    def running(self, schedule_id: Optional[str]) -> Optional[bool]:
        """Whether a pipeline is being kept up to date; None if there is nothing to ask."""
        if not schedule_id:
            return None
        status = self.status(schedule_id)
        return bool(status and status["active"] and status["failures"] < FAILURES_BEFORE_STOPPED)

    def status(self, schedule_id: Optional[str]) -> Optional[Dict[str, Any]]:
        with session_scope() as session:
            entry = session.get(ScheduledPipeline, schedule_id or "")
            return {name: getattr(entry, name) for name in _STATUS_FIELDS} if entry else None

    def statuses(self) -> List[Dict[str, Any]]:
        with session_scope() as session:
            entries = (session.query(ScheduledPipeline)
                       .filter(ScheduledPipeline.active.is_(True))
                       .order_by(ScheduledPipeline.registered_at).all())
            return [{name: getattr(e, name) for name in _STATUS_FIELDS} for e in entries]

    # ── running ──────────────────────────────────────────────────────────────
    def run_due(self) -> List[Future]:
        """Hand every pipeline whose interval has passed to a worker, without waiting."""
        due = time.time() - self.interval
        with session_scope() as session:
            waiting = [row.id for row in session.query(ScheduledPipeline.id).filter(
                ScheduledPipeline.active.is_(True),
                or_(ScheduledPipeline.claimed_at.is_(None), ScheduledPipeline.claimed_at <= due))]
        started = []
        for schedule_id in waiting:
            if schedule_id in self._busy:       # still on its last run
                continue
            with session_scope() as session:    # claim it, in case another server is looking
                claimed = (session.query(ScheduledPipeline)
                           .filter(ScheduledPipeline.id == schedule_id,
                                   or_(ScheduledPipeline.claimed_at.is_(None),
                                       ScheduledPipeline.claimed_at <= due))
                           .update({"claimed_at": time.time()}, synchronize_session=False))
            if claimed:
                self._busy.add(schedule_id)
                future = self._pool.submit(self.run_once, schedule_id)
                future.add_done_callback(lambda _, done=schedule_id: self._busy.discard(done))
                started.append(future)
        return started

    def run_once(self, schedule_id: str) -> Optional[Dict[str, Any]]:
        """
        Run one pipeline now. Returns its status, or None if another run of it is going on.
        Errors are recorded in the status, never raised.
        """
        try:
            with self._results.lock(schedule_id) as free:
                if not free:
                    return None
                self._run_and_record(schedule_id)
        except Exception as error:                  # the store database cannot be reached
            logger.warning("could not run %s: %s", schedule_id, error)
            self._record(schedule_id, error=str(error))
        return self.status(schedule_id)

    def _run_and_record(self, schedule_id: str) -> None:
        with session_scope() as session:
            entry = session.get(ScheduledPipeline, schedule_id)
            if entry is None or not entry.active:
                return
            yaml_text, name, since = entry.pipeline_yaml, entry.pipeline_name, entry.alerts_since
        started = time.monotonic()
        counts = {"written": 0, "deleted": 0, "total": 0, "alerts": 0}
        errors: List[str] = []
        try:
            if since is None:       # alerts concern what happens from the first run on
                since = self._reader.now()
                with session_scope() as session:
                    session.get(ScheduledPipeline, schedule_id).alerts_since = since
            spec = parse_pipeline_yaml(yaml_text)
            tables = self._reader.describe_tables(spec.source.table_names())
            built = self._compiler.build(spec, tables, alerts_since=since)
        except Exception as error:
            errors.append(str(error))
            built = None
        for query in built.queries if built else []:
            sink = next(s for s in spec.sink if s.id == query.sink_id)
            try:                    # one failing sink does not stop the others
                self._run_sink(schedule_id, name, sink, query, counts)
            except Exception as error:
                logger.warning("%s: sink %s failed: %s", name, query.sink_id, error)
                errors.append(f"{query.sink_id}: {error}")
        if errors:
            self._reader.clear_cache()              # the tables may have changed
        self._record(schedule_id, counts=counts, error="; ".join(errors)[:600] or None,
                     duration_ms=int((time.monotonic() - started) * 1000))

    def _run_sink(self, schedule_id: str, name: str, sink, query: SinkQuery,
                  counts: Dict[str, int]) -> None:
        if not (query.table or isinstance(sink, (SlackSink, PostgresWriteSink))):
            return                                  # email, Redis, push: nothing delivers them
        result = self._reader.read_only(query.sql, self._settings.query_timeout_seconds,
                                        self._settings.max_result_rows)
        width = len(query.columns)
        order_at = (query.columns.index(query.order_column)
                    if query.one_row_per_key and query.order_column in query.columns else None)
        rows = keyed_rows(result["rows"], width, query.key_count, query.one_row_per_key, order_at)

        if query.table:
            types = self._reader.query_types(query.sql)
            columns = {column: types[column] for column in query.columns}
            self._results.ensure_table(query.table.split(".", 1)[1], columns)
            changed = self._results.sync(query.table, columns, rows)
            for key, value in changed.items():
                counts[key] += value
            return

        counts["total"] += len(rows)
        topic = f"{schedule_id}:{sink.id}"
        named = {key: dict(zip(query.columns, values)) for key, values in rows.items()}
        if isinstance(sink, SlackSink):
            counts["alerts"] += self._alerts.evaluate(topic, sink, named, name)
            return

        def write(row: dict) -> bool:
            self._writer.write(sink.table, row, sink.write_mode.value, sink.match_key)
            return True

        counts["written"] += act_on_new_rows(topic, named, write)

    def _record(self, schedule_id: str, counts: Optional[dict] = None,
                error: Optional[str] = None, duration_ms: int = 0) -> None:
        now, counts = time.time(), counts or {}
        with session_scope() as session:
            entry = session.get(ScheduledPipeline, schedule_id)
            if entry is None:
                return
            entry.last_run_at, entry.duration_ms = now, duration_ms
            entry.runs = (entry.runs or 0) + 1
            entry.rows_written = counts.get("written", 0)
            entry.rows_deleted = counts.get("deleted", 0)
            entry.total_rows_written = (entry.total_rows_written or 0) + entry.rows_written
            entry.alerts_sent = (entry.alerts_sent or 0) + counts.get("alerts", 0)
            entry.last_error = error
            if error:
                entry.failures = (entry.failures or 0) + 1
            else:
                entry.failures, entry.last_success_at = 0, now
                entry.rows_total = counts.get("total", 0)

    # ── the background thread ────────────────────────────────────────────────
    @property
    def alive(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def start(self) -> None:
        if self.alive:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="scheduler", daemon=True)
        self._thread.start()
        logger.info("scheduler started: every %s s", self.interval)

    def stop(self) -> None:
        self._stop.set()

    def _loop(self) -> None:
        ready = False
        while not self._stop.is_set():
            try:
                if not ready:
                    initialise_database()
                    ready = True
                self.run_due()
                self.last_tick = time.time()
            except Exception as error:
                logger.warning("scheduler is waiting for the database: %s", error)
                self._stop.wait(5)
            self._stop.wait(min(1.0, self.interval))


#: One scheduler for the whole process.
scheduler = Scheduler(get_settings(), stack_clients.postgres_schema, stack_clients.results_store,
                      stack_clients.store_writer, stack_clients.slack)
