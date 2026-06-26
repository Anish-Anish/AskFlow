"""
Engineer persona: review what the model wrote, edit it, approve or reject it.

GET  /api/v1/review/queue          pipelines waiting for approval
GET  /api/v1/review/{id}           one pipeline: YAML, Postgres SQL and the checks
POST /api/v1/review/{id}/use-existing  answer with a running pipeline instead
POST /api/v1/review/{id}/stop      take a running pipeline off the scheduler
PUT  /api/v1/review/{id}/pipeline  save an edited YAML and re-validate it
POST /api/v1/review/{id}/approve   deploy it, streaming each step back (SSE)
POST /api/v1/review/{id}/reject    send it back to the requester
GET  /api/v1/review/deployed       pipelines the scheduler is running
"""
import asyncio
import json
import logging
import queue
import threading
from datetime import datetime, timezone
from typing import Iterator, List

from flask import Blueprint, Response, abort, jsonify, request

from backend.api.models import (
    ApproveRequest, DeployedPipeline, DeployedResponse, EditPipelineRequest,
    EditPipelineResponse, ModelInfo, RejectRequest, ReviewDetailResponse,
    ReviewQueueItem, ReviewQueueResponse, SimilarPipeline, StopRequest, UseExistingRequest,
)
from backend.core.database import (
    PipelineRequest, PipelineStatus, get_request, list_requests_by_status, session_scope,
)
from backend.core.dependencies import (
    deployment_agent, postgres_schema, scheduler, settings, sql_builder, validator,
)
from backend.pipeline import meaning, preview
from backend.pipeline.spec import ResultTableSink, parse_pipeline_yaml
from backend.agents.deployment_agent import schedule_id_in
from backend.services import notices, repeats
from backend.services.stack_clients import StackError

logger = logging.getLogger(__name__)
router = Blueprint("engineer", __name__, url_prefix="/api/v1/review")


@router.get("/queue")
def get_review_queue():
    """Everything waiting for the engineer, newest first."""
    with session_scope() as session:
        records = list_requests_by_status(session, PipelineStatus.PENDING_REVIEW)
        items = [ReviewQueueItem(
            request_id=r.id, pipeline_name=r.pipeline_name or "generated_pipeline",
            question=r.question, requested_by=r.requested_by,
            requested_by_role=r.requested_by_role or "", minutes_ago=r.age_minutes(),
            correction_attempts=r.correction_attempts or 0,
            asked_times=repeats.asked_times(session, r.id)) for r in records]
        return jsonify(ReviewQueueResponse(total_pending=len(items), queue=items).model_dump())


@router.get("/deployed")
def get_deployed_pipelines():
    """Running pipelines, and what each has produced so far."""
    with session_scope() as session:
        records = list_requests_by_status(session, PipelineStatus.LIVE)
        deployed = []
        for record in records:
            runs = scheduler.status(record.schedule_id) or {}
            deployed.append(DeployedPipeline(
                request_id=record.id, pipeline_name=record.pipeline_name,
                schedule_id=record.schedule_id,
                state=_state_of(runs), rows_total=runs.get("rows_total") or 0,
                alerts_sent=runs.get("alerts_sent") or 0,
                requested_by=record.requested_by, reviewed_by=record.reviewed_by,
                minutes_ago=record.age_minutes(), result_table=record.result_table,
                github_commit_sha=(record.github_commit_sha or "")[:7] or None))
        return jsonify(DeployedResponse(deployed=deployed).model_dump())


@router.get("/<request_id>")
def get_review_detail(request_id: str):
    """Everything the engineer needs to judge one generated pipeline."""
    with session_scope() as session:
        record = _require(session, request_id)
        source_tables, sink_targets = _describe_pipeline(record.pipeline_yaml)
        return jsonify(ReviewDetailResponse(
            **_review_checks(session, record),
            asked_times=repeats.asked_times(session, record.id),
            request_id=record.id,
            pipeline_name=record.pipeline_name or "generated_pipeline",
            question=record.question,
            pipeline_yaml=record.pipeline_yaml or "",
            pipeline_sql=record.pipeline_sql or "",
            source_tables=source_tables,
            sink_targets=sink_targets,
            validation_checks=record.validation_checks or [],
            validation_errors=record.validation_errors or [],
            model_info=ModelInfo(
                model_name=record.model_name or "",
                generation_time_ms=record.generation_time_ms or 0,
                correction_attempts=record.correction_attempts or 0)).model_dump())


@router.get("/<request_id>/preview")
def preview_rows(request_id: str):
    """Sample result rows, from the store data as it is now."""
    with session_scope() as session:
        record = _require(session, request_id)
        yaml_text, period = record.pipeline_yaml, record.period_minutes
        top = (record.narrowing or {}).get("top")
    try:
        spec = parse_pipeline_yaml(yaml_text or "")
        built = sql_builder.build(spec, validator.describe_tables(spec.source.table_names()))
        sql, note = preview.preview_sql(spec, built, settings.postgres_schema, period,
                                        top=top)
        result = postgres_schema.preview(sql)
    except (StackError, ValueError, KeyError) as error:
        abort(422, description=f"No sample rows: {getattr(error, 'message', error)}")
    return jsonify({**result, "note": note})


@router.put("/<request_id>/pipeline")
def save_edited_pipeline(request_id: str):
    """Re-validate an engineer's edit and keep it only if it is still valid."""
    body = EditPipelineRequest.model_validate(request.get_json(silent=True) or {})
    result = validator.validate_yaml(body.pipeline_yaml)
    if not result.valid:
        return jsonify(EditPipelineResponse(valid=False, validation_checks=result.checks,
                                            validation_errors=result.errors).model_dump())
    with session_scope() as session:
        record = _require_waiting(session, request_id)
        record.pipeline_yaml = body.pipeline_yaml
        record.pipeline_name = result.spec.name
        record.pipeline_sql = result.built.script() if result.built else ""
        record.result_table = result.built.result_table if result.built else None
        record.fingerprint = meaning.fingerprint(result.spec)
        record.shape = meaning.shape(result.spec)
        record.validation_checks = result.checks
        record.validation_errors = []
        record.reviewed_by = body.edited_by
    return jsonify(EditPipelineResponse(valid=True, validation_checks=result.checks,
                                        pipeline_sql=result.built.script() if result.built else "").model_dump())


@router.post("/<request_id>/reject")
def reject_pipeline(request_id: str):
    """Send the request back to the requester, and tell them on Slack."""
    body = RejectRequest.model_validate(request.get_json(silent=True) or {})
    with session_scope() as session:
        record = _require_waiting(session, request_id)
        asked_by = repeats.askers(session, record)
        record.status = PipelineStatus.REJECTED.value
        record.reviewed_by = body.rejected_by
        record.rejection_reason = body.reason
        question = record.question
        repeats.settle_followers(session, record)

    notices.send("business", notices.sent_back(question, asked_by, body.rejected_by, body.reason))
    return jsonify({"request_id": request_id, "status": PipelineStatus.REJECTED.value})


@router.post("/<request_id>/stop")
def stop_pipeline(request_id: str):
    """Stop running it; everyone who was answered by it sees that it stopped."""
    body = StopRequest.model_validate(request.get_json(silent=True) or {})
    with session_scope() as session:
        record = _require(session, request_id)
        if record.status != PipelineStatus.LIVE.value or record.reused_from:
            abort(409, description="that pipeline is not running")
        schedule_id = record.schedule_id
    scheduler.unregister(schedule_id)
    with session_scope() as session:
        record = _require(session, request_id)
        record.status = PipelineStatus.STOPPED.value
        record.reviewed_by = body.stopped_by
        for repeat in repeats.followers(session, request_id):
            repeat.status = PipelineStatus.STOPPED.value
    return jsonify({"request_id": request_id, "status": PipelineStatus.STOPPED.value})


@router.post("/<request_id>/use-existing")
def use_existing(request_id: str):
    """Give the requester a running pipeline's answer instead of deploying a new one."""
    body = UseExistingRequest.model_validate(request.get_json(silent=True) or {})
    with session_scope() as session:
        record = _require_waiting(session, request_id)
        existing = _require(session, body.existing_id)
        if existing.status != PipelineStatus.LIVE.value or existing.reused_from:
            abort(409, description="that pipeline is not running")
        question, asked_by = record.question, repeats.askers(session, record)
        for waiting in repeats.followers(session, record.id):
            repeats.follow(waiting, existing, waiting.period_minutes)
        repeats.follow(record, existing, record.period_minutes)
        record.reviewed_by = body.approved_by

    notices.send("business", notices.approved(question, asked_by, body.approved_by, request_id))
    return jsonify({"request_id": request_id, "status": PipelineStatus.LIVE.value})


@router.post("/<request_id>/approve")
def approve_and_deploy(request_id: str) -> Response:
    """
    Approve a pipeline and deploy it, streaming each step as server-sent events.

    Every event is one JSON object: {name, label, status, detail, agent}.
    """
    body = ApproveRequest.model_validate(request.get_json(silent=True) or {})
    with session_scope() as session:
        record = _require_waiting(session, request_id)
        _refuse_a_duplicate(session, record)
        record.status = PipelineStatus.APPROVED.value
        record.reviewed_by = body.approved_by
        pipeline_yaml = record.pipeline_yaml
        question, asked_by = record.question, repeats.askers(session, record)

    result = validator.validate_yaml(pipeline_yaml)
    if not result.valid or result.built is None:
        _set_status(request_id, PipelineStatus.FAILED, errors=result.errors)
        abort(422, description={"error": "pipeline no longer validates",
                                "issues": result.errors})

    return Response(_deploy_and_stream(request_id, result, pipeline_yaml, question, asked_by,
                                       body.approved_by), mimetype="text/event-stream")


def _deploy_and_stream(request_id: str, result, pipeline_yaml: str, question: str,
                       asked_by: List[str], approved_by: str) -> Iterator[str]:
    """
    Run the deployment agent, one line for each finished step.

    It runs in its own thread, so the deployment is completed and recorded even when the
    engineer closes the page halfway.
    """
    lines: queue.Queue = queue.Queue()

    async def deploy() -> None:
        steps = []
        async for step in deployment_agent.deploy(
                request_id=request_id, spec=result.spec, pipeline_yaml=pipeline_yaml,
                built=result.built, question=question, asked_by=asked_by,
                approved_by=approved_by):
            steps.append(step)
            lines.put(step.model_dump_json())
        failed = any(step.status == "failed" for step in steps)
        _finish_deployment(request_id, steps, failed)
        lines.put(_summary(failed))

    def work() -> None:
        try:
            asyncio.run(deploy())
        except Exception as error:
            logger.exception("deployment of %s failed", request_id)
            _set_status(request_id, PipelineStatus.FAILED, errors=[str(error)[:300]])
            lines.put(_summary(failed=True))
        finally:
            lines.put(None)

    _set_status(request_id, PipelineStatus.DEPLOYING)
    threading.Thread(target=work, daemon=True).start()
    return (f"data: {line}\n\n" for line in iter(lines.get, None))


def _summary(failed: bool) -> str:
    return json.dumps({
        "name": "finished", "status": "failed" if failed else "done",
        "label": "Deployment failed" if failed else "Pipeline is live — data is flowing",
        "detail": "", "agent": "deploy_agent"})


def _finish_deployment(request_id: str, steps, failed: bool) -> None:
    with session_scope() as session:
        record = get_request(session, request_id)
        if record is None:
            return
        record.deploy_steps = [step.model_dump() for step in steps]
        record.status = (PipelineStatus.FAILED if failed else PipelineStatus.LIVE).value
        if not failed:
            record.deployed_at = datetime.now(timezone.utc)
        for step in steps:
            if step.name == "commit_to_github" and step.detail.startswith("commit "):
                record.github_commit_sha = step.detail.replace("commit ", "").strip()
            if step.name == "start_schedule":
                record.schedule_id = schedule_id_in(step)
        repeats.settle_followers(session, record)


# ── helpers ──────────────────────────────────────────────────────────────────
def _refuse_a_duplicate(session, record: PipelineRequest) -> None:
    """Two jobs writing the same results would double or mix the numbers."""
    same = repeats.same_meaning(session, record)
    if same and same.status != PipelineStatus.PENDING_REVIEW.value:
        abort(409, description=f"This is the same as the pipeline '{same.pipeline_name}' "
                               f"already running. Use that answer instead.")
    other = repeats.table_clash(session, record)
    if other:
        abort(409, description=f"{record.result_table} is already filled by the running "
                               f"pipeline '{other.pipeline_name}'. Change the table name in "
                               f"the YAML, or stop that pipeline, before approving.")


def _review_checks(session, record: PipelineRequest) -> dict:
    """What the engineer needs to judge the pipeline, beyond the YAML itself."""
    try:
        spec = parse_pipeline_yaml(record.pipeline_yaml or "")
    except Exception:
        return {}
    summary = meaning.describe(spec, settings.results_schema, record.period_minutes,
                               record.narrowing)
    try:
        tables = meaning.columns_used(spec, validator.describe_tables(spec.source.table_names()))
    except Exception as error:                          # the store database is down
        logger.warning("could not read table columns: %s", error)
        tables = [{"name": name, "columns": []} for name in spec.source.table_names()]

    similar = []
    for other in repeats.live_originals(session):
        if other.id == record.id or not record.shape or other.shape != record.shape:
            continue
        theirs = meaning.describe(parse_pipeline_yaml(other.pipeline_yaml),
                                  settings.results_schema, other.period_minutes,
                                  other.narrowing)
        similar.append(SimilarPipeline(
            request_id=other.id, pipeline_name=other.pipeline_name or "pipeline",
            question=other.question, approved_by=other.reviewed_by,
            only_here=[line for line in summary if line not in theirs],
            only_there=[line for line in theirs if line not in summary]))

    return {"summary": summary, "tables": tables, "similar": similar,
            "question_checks": meaning.question_checks(record.question, spec,
                                                       record.period_minutes,
                                                       record.narrowing),
            "warnings": meaning.warnings(spec, settings)}


def _describe_pipeline(pipeline_yaml: str):
    """Source tables and sink targets, for the summary line on the review card."""
    try:
        spec = parse_pipeline_yaml(pipeline_yaml or "")
    except Exception:
        return [], []
    targets = [f"{settings.results_schema}.{sink.table_name}"
               if isinstance(sink, ResultTableSink)
               else getattr(sink, "channel", None) or getattr(sink, "table", None) or sink.type
               for sink in spec.sink]
    return spec.source.table_names(), [str(target) for target in targets]


def _state_of(runs: dict) -> str:
    if not runs.get("active"):
        return "NOT_SCHEDULED"
    return "FAILING" if runs["failures"] else "RUNNING"


def _set_status(request_id: str, status: PipelineStatus, errors=None) -> None:
    with session_scope() as session:
        record = get_request(session, request_id)
        if record:
            record.status = status.value
            if errors is not None:
                record.validation_errors = errors
            if status == PipelineStatus.FAILED:
                repeats.settle_followers(session, record)


def _require(session, request_id: str) -> PipelineRequest:
    record = get_request(session, request_id)
    if record is None:
        abort(404, description=f"request '{request_id}' not found")
    return record


def _require_waiting(session, request_id: str) -> PipelineRequest:
    """A request that is waiting for the engineer. Anything else can no longer be decided on."""
    record = _require(session, request_id)
    if record.status != PipelineStatus.PENDING_REVIEW.value:
        abort(409, description=f"request is '{record.status}', not pending review")
    return record
