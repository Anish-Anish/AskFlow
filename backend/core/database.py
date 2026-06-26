"""
Studio database: one table holding every pipeline request and what happened to it.

A request is created when a business user asks a question and is updated in place as
it moves through the flow:

    generating -> validating -> pending_review -> approved -> deploying -> live
                                      |
                                      +-> rejected / failed
"""
from contextlib import contextmanager
from datetime import datetime, timezone
from enum import Enum
from typing import Iterator, List, Optional

from sqlalchemy import (
    JSON, Boolean, Column, DateTime, Float, Integer, String, Text, create_engine, inspect, text,
)
from sqlalchemy.orm import Session, declarative_base, sessionmaker

from backend.core.config import get_settings

Base = declarative_base()
_engine = None
_SessionFactory = None


def _get_session_factory():
    """Build the engine on first use so importing this module needs no database."""
    global _engine, _SessionFactory
    if _SessionFactory is None:
        _engine = create_engine(get_settings().studio_db_url, pool_pre_ping=True)
        _SessionFactory = sessionmaker(bind=_engine, expire_on_commit=False)
    return _SessionFactory


class PipelineStatus(str, Enum):
    GENERATING = "generating"          # fine-tuned model is writing the pipeline
    VALIDATING = "validating"          # checking it against the live schema
    PENDING_REVIEW = "pending_review"  # waiting for the data engineer
    APPROVED = "approved"              # approved, deployment about to start
    DEPLOYING = "deploying"            # commit -> result table -> scheduler -> notify
    LIVE = "live"                      # the scheduler runs it
    REJECTED = "rejected"              # sent back to the requester
    FAILED = "failed"                  # generation, validation or deployment gave up
    STOPPED = "stopped"                # the engineer took it off the scheduler


class PipelineRequest(Base):
    """One business question and the pipeline generated from it."""

    __tablename__ = "pipeline_requests"

    id = Column(String(40), primary_key=True)
    question = Column(Text, nullable=False)
    requested_by = Column(String(80), nullable=False)
    requested_by_role = Column(String(80), default="")
    status = Column(String(30), default=PipelineStatus.GENERATING.value, index=True)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc),
                        onupdate=lambda: datetime.now(timezone.utc))

    # ── what the fine-tuned model produced ───────────────────────────────────
    pipeline_name = Column(String(200), default="")
    pipeline_yaml = Column(Text, default="")
    model_name = Column(String(120), default="")
    generation_time_ms = Column(Integer, default=0)
    correction_attempts = Column(Integer, default=0)

    # ── validation ───────────────────────────────────────────────────────────
    validation_checks = Column(JSON, default=list)   # ["All 3 source tables exist", ...]
    validation_errors = Column(JSON, default=list)   # populated only when it failed

    # ── review ───────────────────────────────────────────────────────────────
    reviewed_by = Column(String(80))
    rejection_reason = Column(Text)

    # ── deployment ───────────────────────────────────────────────────────────
    schedule_id = Column(String(64))                 # its entry in scheduled_pipelines
    pipeline_sql = Column(Text, default="")          # the Postgres SQL it runs
    github_commit_sha = Column(String(64))
    result_table = Column(String(200))               # Postgres table answers read from
    deployed_at = Column(DateTime(timezone=True))
    deploy_steps = Column(JSON, default=list)        # [{name, status, detail}, ...]

    # ── repeats ──────────────────────────────────────────────────────────────
    fingerprint = Column(String(64), index=True)     # what the pipeline does
    shape = Column(String(64))                       # what it is about
    reused_from = Column(String(40), index=True)     # the earlier request it repeats
    hidden = Column(Boolean, default=False)          # removed from the asker's history
    period_minutes = Column(Integer)                 # "last N minutes" added up on read
    narrowing = Column(JSON)                         # filters and "top N" applied on read

    def age_minutes(self) -> int:
        created = self.created_at or datetime.now(timezone.utc)
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        return int((datetime.now(timezone.utc) - created).total_seconds() // 60)


class SentAlert(Base):
    """A row an alert was already sent for, so it is not sent again."""

    __tablename__ = "sent_alerts"

    topic = Column(String(250), primary_key=True)          # "<schedule id>:<sink id>"
    row_key = Column(Text, primary_key=True)
    sent_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))


class ScheduledPipeline(Base):
    """
    A pipeline the scheduler runs, and how its runs are going. Times are seconds since
    1970, so every database stores and compares them the same way.
    """

    __tablename__ = "scheduled_pipelines"

    id = Column(String(40), primary_key=True)              # "sch_..."
    request_id = Column(String(40), index=True)
    pipeline_name = Column(String(200), default="")
    pipeline_yaml = Column(Text, default="")
    active = Column(Boolean, default=True, index=True)
    registered_at = Column(Float, default=0)
    alerts_since = Column(String(32))                      # the store database's clock

    claimed_at = Column(Float)                             # when the last run started
    last_run_at = Column(Float)                            # when it finished
    last_success_at = Column(Float)
    duration_ms = Column(Integer, default=0)
    runs = Column(Integer, default=0)
    failures = Column(Integer, default=0)                  # in a row
    last_error = Column(Text)
    rows_written = Column(Integer, default=0)              # new or changed, last run
    rows_deleted = Column(Integer, default=0)              # last run
    rows_total = Column(Integer, default=0)                # matching now
    total_rows_written = Column(Integer, default=0)
    alerts_sent = Column(Integer, default=0)               # since registration


def initialise_database() -> None:
    """Create the table, or add columns added since it was created. Runs once on startup."""
    _get_session_factory()
    Base.metadata.create_all(_engine)
    existing = {column["name"] for column in inspect(_engine).get_columns("pipeline_requests")}
    with _engine.begin() as connection:
        for column in PipelineRequest.__table__.columns:
            if column.name not in existing:
                kind = column.type.compile(_engine.dialect)
                connection.execute(text(
                    f"ALTER TABLE pipeline_requests ADD COLUMN {column.name} {kind}"))


def recover_interrupted_requests() -> None:
    """
    Requests that were being worked on when the server stopped. A question has to be asked
    again; a deployment goes back to the engineer (deploying it twice does no harm).
    """
    building = (PipelineStatus.GENERATING.value, PipelineStatus.VALIDATING.value)
    deploying = (PipelineStatus.APPROVED.value, PipelineStatus.DEPLOYING.value)
    with session_scope() as session:
        requests = session.query(PipelineRequest)
        requests.filter(PipelineRequest.status.in_(building)).update(
            {"status": PipelineStatus.FAILED.value,
             "rejection_reason": "The server restarted before this was built. Please ask again."},
            synchronize_session=False)
        requests.filter(PipelineRequest.status.in_(deploying)).update(
            {"status": PipelineStatus.PENDING_REVIEW.value}, synchronize_session=False)


@contextmanager
def session_scope() -> Iterator[Session]:
    """Transactional session: commits on success, rolls back on error."""
    session = _get_session_factory()()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


# ── queries used by the routers ──────────────────────────────────────────────
def get_request(session: Session, request_id: str) -> Optional[PipelineRequest]:
    return session.get(PipelineRequest, request_id)


def list_requests_by_requester(session: Session, requester: str, limit: int = 20
                               ) -> List[PipelineRequest]:
    return (session.query(PipelineRequest)
            .filter(PipelineRequest.requested_by == requester,
                    PipelineRequest.hidden.isnot(True))
            .order_by(PipelineRequest.created_at.desc())
            .limit(limit).all())


def list_requests_by_status(session: Session, status: PipelineStatus) -> List[PipelineRequest]:
    """Pipelines in one state. Repeats of another request are left out."""
    return (session.query(PipelineRequest)
            .filter(PipelineRequest.status == status.value,
                    PipelineRequest.reused_from.is_(None))
            .order_by(PipelineRequest.created_at.desc()).all())


def count_live_pipelines(session: Session) -> int:
    return (session.query(PipelineRequest)
            .filter(PipelineRequest.status == PipelineStatus.LIVE.value,
                    PipelineRequest.reused_from.is_(None)).count())
