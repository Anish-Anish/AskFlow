"""
Live monitoring and platform health.

GET  /api/v1/monitor/metrics                    the scheduler and each pipeline's last run
POST /api/v1/monitor/pipelines/{request_id}/run run a live pipeline now, without waiting
GET  /api/v1/monitor/events                     the most recently changed rows of a table
GET  /api/v1/platform/status                    which servers the backend can reach
GET  /api/v1/platform/mcp                       which MCP servers the agents can reach
"""
import asyncio
import logging
from datetime import datetime, timezone

from flask import Blueprint, abort, jsonify, request

from backend.api.models import (
    ChangeEvent, EventFeedResponse, McpStatusResponse, MonitorMetricsResponse,
    PipelineRuns, PlatformStatusResponse, RunResponse, SchedulerStatus, ServiceHealth,
)
from backend.core.database import (
    PipelineStatus, count_live_pipelines, get_request, list_requests_by_status, session_scope,
)
from backend.core.dependencies import (
    github, model_generator, postgres_schema, scheduler, settings, slack, toolbox,
)
from backend.pipeline.postgres_sql import is_time
from backend.services.stack_clients import is_identifier

logger = logging.getLogger(__name__)
router = Blueprint("monitoring", __name__, url_prefix="/api/v1")
# the column that says when a row last changed, best first
_CHANGE_COLUMNS = ("updated_at", "last_updated", "created_at", "requested_at", "order_date")


@router.get("/monitor/metrics")
def get_monitor_metrics():
    """What the scheduler has done for each live pipeline."""
    with session_scope() as session:
        live = [(r.pipeline_name, r.id, r.schedule_id)
                for r in list_requests_by_status(session, PipelineStatus.LIVE)]
    pipelines = [_pipeline_status(*entry) for entry in live]
    return jsonify(MonitorMetricsResponse(
        active_pipelines=len(pipelines),
        scheduler=SchedulerStatus(running=scheduler.alive, interval_seconds=scheduler.interval,
                                  last_tick_at=_utc(scheduler.last_tick)),
        pipelines=pipelines).model_dump())


@router.post("/monitor/pipelines/<request_id>/run")
def run_pipeline_now(request_id: str):
    """Run one live pipeline now. Running it twice on the same data writes nothing twice."""
    with session_scope() as session:
        record = get_request(session, request_id)
        if record is None:
            abort(404, description=f"request '{request_id}' not found")
        if record.status != PipelineStatus.LIVE.value:
            abort(409, description=f"request is '{record.status}', not live")
        name, schedule_id = record.pipeline_name, record.schedule_id
    if not (scheduler.status(schedule_id) or {}).get("active"):
        abort(409, description="that pipeline is not on the scheduler")
    ran = scheduler.run_once(schedule_id) is not None
    return jsonify(RunResponse(ran=ran, pipeline=_pipeline_status(
        name, request_id, schedule_id)).model_dump())


@router.get("/monitor/events")
def get_event_feed():
    """The rows of one table that changed most recently. Deleted rows cannot be seen."""
    table = request.args.get("table", "orders")
    limit = max(1, min(_int_query_param("limit", 20), 100))
    found = postgres_schema.describe_tables([table]).get(table) if is_identifier(table) else None
    if found is None:
        abort(404, description=f"table '{table}' does not exist")
    times = [c.name for c in found.columns if is_time(c.data_type)]
    column = next((c for c in _CHANGE_COLUMNS if c in times), times[0] if times else None)
    rows = postgres_schema.recent_rows(table, column, limit) if column else []
    events = [ChangeEvent(
        timestamp=row[column].strftime("%H:%M:%S"), table=table,
        change="new" if row.get(column) == row.get("created_at") else "changed",
        summary=_summarise_row(row)) for row in rows]
    return jsonify(EventFeedResponse(events=events).model_dump())


@router.get("/platform/status")
def get_platform_status():
    """One row per server, so the UI can show what is up before anything is asked."""
    model = _safe(model_generator.model_name)
    services = [
        ServiceHealth(name="Postgres", connected=bool(_safe(postgres_schema.is_reachable)),
                      detail="source data and results"),
        ServiceHealth(name="Scheduler", connected=scheduler.alive,
                      detail=f"runs pipelines every {scheduler.interval:g} s"),
        ServiceHealth(name="Slack", connected=slack.is_set_up(), set_up=slack.is_set_up(),
                      detail="messages and alerts"),
        ServiceHealth(name="GitHub", connected=bool(_safe(github.is_reachable)),
                      set_up=bool(settings.github_token),
                      detail="keeps a copy of approved pipelines"),
        ServiceHealth(name="AI model", connected=bool(model),
                      detail=model or settings.model_name),
    ]
    with session_scope() as session:
        active = count_live_pipelines(session)
    return jsonify(PlatformStatusResponse(services=services, active_pipelines=active).model_dump())


@router.get("/platform/mcp")
def get_mcp_status():
    """Which MCP servers the agents can reach, and how many tools each serves."""
    return jsonify(McpStatusResponse(tools=asyncio.run(toolbox.status())).model_dump())


# ── helpers ──────────────────────────────────────────────────────────────────
def _int_query_param(name: str, default: int) -> int:
    raw = request.args.get(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        abort(422, description=f"query parameter '{name}' must be an integer")


def _safe(check):
    """The check's answer, or None when it fails."""
    try:
        return check()
    except Exception:
        return None


def _utc(seconds) -> str:
    if not seconds:
        return None
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="seconds")


def _pipeline_status(name: str, request_id: str, schedule_id: str) -> PipelineRuns:
    status = dict(scheduler.status(schedule_id) or {})
    if not status:
        status["last_error"] = "not on the scheduler"
    status["last_run_at"] = _utc(status.get("last_run_at"))
    status["last_success_at"] = _utc(status.get("last_success_at"))
    status.pop("request_id", None)
    status.pop("pipeline_name", None)
    fields = {k: v for k, v in status.items()
              if k in PipelineRuns.model_fields and v is not None}
    return PipelineRuns(
        pipeline_name=name, request_id=request_id, schedule_id=schedule_id, **fields)


def _summarise_row(row: dict, max_fields: int = 4) -> str:
    """A short 'key=value · key=value' line for the event feed."""
    parts = [f"{key}={value}" for key, value in list(row.items())[:max_fields]
             if value is not None]
    return " · ".join(parts)
