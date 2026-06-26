"""
Business persona: ask a question, watch it build, read the answer.

POST /api/v1/pipelines/ask          start a request (the agent runs in the background)
GET  /api/v1/pipelines/{id}/status  where it is in the flow
GET  /api/v1/pipelines/{id}/answer  the live rows, once it is deployed
GET  /api/v1/pipelines/history      this user's recent questions
GET  /api/v1/pipelines/library      approved answers, shared by all business users
GET  /api/v1/pipelines/suggestions  example questions for the landing page

What happens to a question:

    the model writes the pipeline  ->  the validator checks it
        the same as a running pipeline   ->  that pipeline's answer, at once
        new                              ->  the data engineers are told on Slack
"""
import asyncio
import logging
import threading
import uuid

from flask import Blueprint, abort, jsonify, request

from backend.api.models import (
    AskRequest, AskResponse, HistoryItem, HistoryResponse, LibraryItem,
    LibraryResponse, PipelineStatusResponse, Suggestion, SuggestionsResponse,
)
from backend.core.database import (
    PipelineRequest, PipelineStatus, get_request, list_requests_by_requester, session_scope,
)
from backend.core.dependencies import answer_reader, authoring_agent, scheduler, validator
from backend.pipeline import meaning, narrow, rolling
from backend.pipeline.spec import parse_pipeline_yaml
from backend.services import notices, repeats
from backend.services.stack_clients import StackError

logger = logging.getLogger(__name__)
router = Blueprint("business", __name__, url_prefix="/api/v1/pipelines")

_SUGGESTIONS = [
    Suggestion(label="Sales per store",
               question="Total sales per store in the last 10 minutes"),
    Suggestion(label="Sales by category",
               question="Sales by category, excluding returns, in a 10-minute window "
                        "grouped by store and region"),
    Suggestion(label="High return stores",
               question="Alert when any store has more than 20 returns in 30 minutes"),
    Suggestion(label="Low inventory",
               question="Alert me when inventory falls below 5 units in any warehouse"),
    Suggestion(label="Platinum customer spend",
               question="PLATINUM customer spend by region this hour"),
    Suggestion(label="Channel GMV",
               question="Hourly GMV by channel, ONLINE versus IN_STORE"),
]


@router.post("/ask")
def ask_question():
    """Record the question and start the authoring agent in the background."""
    body = AskRequest.model_validate(request.get_json(silent=True) or {})
    request_id = f"req_{uuid.uuid4().hex[:10]}"
    with session_scope() as session:
        session.add(PipelineRequest(
            id=request_id, question=body.question.strip(),
            requested_by=body.requested_by, requested_by_role=body.requested_by_role,
            status=PipelineStatus.GENERATING.value))

    start_background_work(build_pipeline_for_request(request_id))
    return jsonify(AskResponse(request_id=request_id,
                               status=PipelineStatus.GENERATING.value).model_dump())


@router.get("/suggestions")
def get_suggestions():
    """Example questions shown before the user has asked anything."""
    return jsonify(SuggestionsResponse(suggestions=_SUGGESTIONS).model_dump())


@router.get("/history")
def get_history():
    """The requester's recent questions, newest first."""
    requested_by = request.args.get("requested_by", "Priya")
    limit = _int_query_param("limit", 10)
    with session_scope() as session:
        records = list_requests_by_requester(session, requested_by, limit)
        return jsonify(HistoryResponse(requests=[
            HistoryItem(request_id=r.id, question=r.question, status=r.status,
                        minutes_ago=r.age_minutes())
            for r in records]).model_dump())


@router.get("/library")
def get_library():
    """Every approved, running answer, newest first. Repeats are counted, not listed."""
    with session_scope() as session:
        records = sorted(repeats.live_originals(session),
                         key=lambda r: r.deployed_at or r.created_at, reverse=True)
        return jsonify(LibraryResponse(answers=[
            LibraryItem(request_id=r.id, question=r.question, requested_by=r.requested_by,
                        title=(r.pipeline_name or "answer").replace("_", " ").capitalize(),
                        approved_by=r.reviewed_by,
                        approved_at=r.deployed_at.isoformat() if r.deployed_at else None,
                        asked_times=repeats.asked_times(session, r.id),
                        any_period=r.period_minutes is not None,
                        running=scheduler.running(r.schedule_id))
            for r in records]).model_dump())


@router.get("/<request_id>/status")
def get_status(request_id: str):
    """Status plus the six-step journey the UI draws."""
    with session_scope() as session:
        record = _require(session, request_id)
        response = PipelineStatusResponse.from_record(record)
        original = get_request(session, record.reused_from) if record.reused_from else None
        response.reused_question = original.question if original else None
        response.narrowed = (record.narrowing or {}).get("words", [])
        if record.status == PipelineStatus.LIVE.value:
            response.running = scheduler.running(record.schedule_id)
        return jsonify(response.model_dump())


@router.get("/<request_id>/answer")
def get_answer(request_id: str):
    """The rows the deployed pipeline has written so far."""
    with session_scope() as session:
        record = _require(session, request_id)
        answer = answer_reader.read_answer(record)
        if scheduler.running(record.schedule_id) is False:
            answer.is_live = False
        return jsonify(answer.model_dump())


@router.delete("/<request_id>")
def delete_request(request_id: str):
    """
    Remove a conversation from the user's history.

    A request whose pipeline is running, or that others are waiting on, is only hidden:
    removing it would lose the pipeline for everyone else.
    """
    with session_scope() as session:
        record = _require(session, request_id)
        needed = (record.status in (PipelineStatus.LIVE.value, PipelineStatus.APPROVED.value,
                                    PipelineStatus.DEPLOYING.value)
                  or repeats.followers(session, request_id))
        if needed:
            record.hidden = True
        else:
            session.delete(record)
    return jsonify({"deleted": request_id})


# ── background work ──────────────────────────────────────────────────────────
def start_background_work(coroutine) -> None:
    """Run the authoring agent without making the caller wait for the model."""
    threading.Thread(target=asyncio.run, args=(coroutine,), daemon=True).start()


async def build_pipeline_for_request(request_id: str) -> None:
    """
    Run the authoring agent and store what it produced.

    Ends in pending_review when the pipeline validated, or failed when the model could
    not produce a valid one within the allowed correction attempts.
    """
    with session_scope() as session:
        record = get_request(session, request_id)
        if record is None:
            return
        question = record.question
        original = repeats.same_question(session, record)
        if original:                       # asked before in the same words: no AI needed
            repeats.follow(record, original, original.period_minutes, original.narrowing)
            return
        record.status = PipelineStatus.VALIDATING.value

    try:
        state = await authoring_agent.run(question)
    except Exception as error:
        logger.exception("authoring failed for %s", request_id)
        _mark_failed(request_id, error)
        return

    result = state.get("result")
    pipeline_yaml, period = state.get("pipeline_yaml", ""), None
    generated, tables = None, {}           # as the model wrote it, before any rolling up
    view = None                            # a "top N" applied when the rows are read
    if state.get("valid") and result and result.spec:
        generated = result.spec
        try:
            tables = validator.describe_tables(generated.source.table_names())
        except Exception as error:         # without the columns, nothing is narrowed
            logger.warning("could not read the columns for %s: %s", request_id, error)
        # "last N minutes": keep one-minute totals, so any N is answered by one pipeline
        result, pipeline_yaml, period, view = rolling.as_asked(question, result,
                                                               pipeline_yaml, validator)
    with session_scope() as session:
        record = get_request(session, request_id)
        if record is None:
            return
        record.pipeline_yaml = pipeline_yaml
        record.period_minutes = period
        record.narrowing = view
        record.model_name = state.get("model_name", "")
        record.generation_time_ms = state.get("generation_time_ms", 0)
        record.correction_attempts = state.get("attempts", 0)
        record.validation_checks = state.get("checks", [])
        record.validation_errors = state.get("errors", [])

        if state.get("valid") and result and result.spec:
            record.pipeline_name = result.spec.name
            record.pipeline_sql = result.built.script() if result.built else ""
            record.result_table = result.built.result_table if result.built else None
            record.fingerprint = meaning.fingerprint(result.spec)
            record.shape = meaning.shape(result.spec)
            original = repeats.same_meaning(session, record)
            if original and view:          # its columns may have other names
                view = rolling.top_in_words_of(parse_pipeline_yaml(original.pipeline_yaml),
                                               result.spec, view)
                original = original if view else None
            if original and not narrow.left_out(question, generated, period):
                repeats.follow(record, original, period, view)     # nothing new to run
            elif not original and (found := repeats.covering(session, record, generated, tables)):
                repeats.follow(record, *found)               # part of a running answer
            else:
                record.status = PipelineStatus.PENDING_REVIEW.value
        else:
            record.status = PipelineStatus.FAILED.value
            record.rejection_reason = ("The pipeline could not be validated against the "
                                       "database. Try rephrasing your question.")
        waits = record.status == PipelineStatus.PENDING_REVIEW.value and not record.reused_from
        name, asked_by = record.pipeline_name, record.requested_by

    if waits:                      # after it is saved, so the engineer finds it in the queue
        notices.send("engineers", notices.review_needed(question, asked_by, name))


def _mark_failed(request_id: str, error: Exception) -> None:
    reason = "Something went wrong while building your pipeline."
    if isinstance(error, StackError):
        reason = f"There was a problem with the {error.service}: {error.message[:300]}"
    with session_scope() as session:
        record = get_request(session, request_id)
        if record:
            record.status = PipelineStatus.FAILED.value
            record.validation_errors = [str(error)[:300]]
            record.rejection_reason = reason


def _int_query_param(name: str, default: int) -> int:
    raw = request.args.get(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        abort(422, description=f"query parameter '{name}' must be an integer")


def _require(session, request_id: str) -> PipelineRequest:
    record = get_request(session, request_id)
    if record is None:
        abort(404, description=f"request '{request_id}' not found")
    return record
