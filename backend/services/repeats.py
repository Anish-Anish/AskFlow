"""
Stops the same question being built, reviewed and run twice.

A repeat "follows" the first request (the original): it shows the original's live answer
at once, or waits for the same review and gets the same outcome. A narrower question (one
region, a top 3) follows a running original too, with the difference applied when its rows
are read. Only originals are shown to the engineer, counted and monitored.
"""
import re
from typing import Dict, List, Optional, Tuple

from backend.core.database import PipelineRequest, PipelineStatus
from backend.pipeline import narrow
from backend.pipeline.spec import PipelineSpec, parse_pipeline_yaml
from backend.services.scheduler import scheduler
from backend.services.stack_clients import PostgresTable, StackError, results_store

_OPEN = (PipelineStatus.LIVE.value, PipelineStatus.PENDING_REVIEW.value,
         PipelineStatus.APPROVED.value, PipelineStatus.DEPLOYING.value)
_WAITING = (PipelineStatus.PENDING_REVIEW.value, PipelineStatus.APPROVED.value,
            PipelineStatus.DEPLOYING.value)


def _plain(question: str) -> str:
    """A question without the differences in capitals, spaces and punctuation."""
    return " ".join(re.findall(r"\w+", question.lower()))


def _usable(record: PipelineRequest) -> bool:
    """False for a live pipeline the scheduler is no longer keeping up to date."""
    return (record.status != PipelineStatus.LIVE.value
            or scheduler.running(record.schedule_id) is not False)


def _originals(session, statuses=_OPEN):
    # live first, then the oldest, so everyone follows the same one
    records = (session.query(PipelineRequest)
               .filter(PipelineRequest.status.in_(statuses),
                       PipelineRequest.reused_from.is_(None))
               .order_by(PipelineRequest.created_at).all())
    return sorted(records, key=lambda r: r.status != PipelineStatus.LIVE.value)


def live_originals(session) -> List[PipelineRequest]:
    return _originals(session, (PipelineStatus.LIVE.value,))


def same_question(session, record: PipelineRequest) -> Optional[PipelineRequest]:
    """An earlier request with the same words: an original, or else a repeat of one."""
    wanted = _plain(record.question)
    earlier = (session.query(PipelineRequest)
               .filter(PipelineRequest.status.in_(_OPEN),
                       PipelineRequest.reused_from.isnot(None))
               .order_by(PipelineRequest.created_at).all())
    return next((other for other in _originals(session) + earlier
                 if other.id != record.id and _plain(other.question) == wanted
                 and _usable(other)), None)


def same_meaning(session, record: PipelineRequest) -> Optional[PipelineRequest]:
    if not record.fingerprint:
        return None
    return next((other for other in _originals(session)
                 if other.id != record.id and other.fingerprint == record.fingerprint
                 and _usable(other)), None)


def covering(session, record: PipelineRequest, spec: PipelineSpec,
             tables: Dict[str, PostgresTable]
             ) -> Optional[Tuple[PipelineRequest, Optional[int], dict]]:
    """A running pipeline whose rows answer this narrower question, and what to apply."""
    for other in live_originals(session):
        if other.id == record.id or not _usable(other):
            continue
        try:
            running = parse_pipeline_yaml(other.pipeline_yaml)
        except Exception:
            continue

        def spelled(column: str, value: str, table=other.result_table) -> Optional[str]:
            try:
                return results_store.spelling(table, column, value)
            except StackError:
                return None

        found = narrow.narrowing(record.question, spec, running, tables, spelled)
        if found:
            return (other, *found)
    return None


def table_clash(session, record: PipelineRequest) -> Optional[PipelineRequest]:
    """A different running pipeline that already fills this pipeline's results table."""
    if not record.result_table:
        return None
    running = _originals(session, (PipelineStatus.LIVE.value, PipelineStatus.APPROVED.value,
                                   PipelineStatus.DEPLOYING.value))
    return next((other for other in running
                 if other.id != record.id and other.result_table == record.result_table), None)


def _copy_outcome(source: PipelineRequest, target: PipelineRequest) -> None:
    for name in ("status", "pipeline_name", "pipeline_yaml", "pipeline_sql", "result_table",
                 "fingerprint", "shape", "validation_checks", "reviewed_by",
                 "rejection_reason", "deployed_at", "schedule_id"):
        setattr(target, name, getattr(source, name))


def follow(record: PipelineRequest, original: PipelineRequest,
           period_minutes: Optional[int], narrowing: Optional[dict] = None) -> None:
    """Make `record` share the original's pipeline, keeping its own period and filters."""
    _copy_outcome(original, record)
    record.reused_from = original.reused_from or original.id
    record.period_minutes = period_minutes
    record.narrowing = narrowing


def followers(session, original_id: str) -> List[PipelineRequest]:
    return (session.query(PipelineRequest)
            .filter(PipelineRequest.reused_from == original_id).all())


def askers(session, original: PipelineRequest) -> List[str]:
    """Everyone waiting for this answer, the first asker first."""
    waiting = [r.requested_by for r in followers(session, original.id) if r.status in _WAITING]
    return list(dict.fromkeys([original.requested_by, *waiting]))


def settle_followers(session, original: PipelineRequest) -> None:
    """Everyone waiting on the original gets its outcome: live, rejected or failed."""
    for record in followers(session, original.id):
        if record.status in _WAITING:
            _copy_outcome(original, record)


def asked_times(session, original_id: str) -> int:
    return 1 + len(followers(session, original_id))
