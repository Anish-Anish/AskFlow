"""
Request and response models for the HTTP API.

These are plain data — no HTML, no CSS class names. The React screens in frontend/
turn them into what people see.
"""
from typing import Any, List, Literal, Optional

from pydantic import BaseModel, Field

from backend.core.database import PipelineRequest, PipelineStatus

# ── the progress trail the business user sees ────────────────────────────────
JOURNEY_LABELS = ["Question received", "AI built pipeline", "Pending with engineer",
                  "Engineer approved", "Pipeline deployed", "Live answer below"]

_JOURNEY_STATES = {
    PipelineStatus.GENERATING:     ["done", "active", "waiting", "waiting", "waiting", "waiting"],
    PipelineStatus.VALIDATING:     ["done", "active", "waiting", "waiting", "waiting", "waiting"],
    PipelineStatus.PENDING_REVIEW: ["done", "done", "active", "waiting", "waiting", "waiting"],
    PipelineStatus.APPROVED:       ["done", "done", "done", "done", "active", "waiting"],
    PipelineStatus.DEPLOYING:      ["done", "done", "done", "done", "active", "waiting"],
    PipelineStatus.LIVE:           ["done", "done", "done", "done", "done", "done"],
    PipelineStatus.REJECTED:       ["done", "done", "rejected", "waiting", "waiting", "waiting"],
    PipelineStatus.FAILED:         ["done", "rejected", "waiting", "waiting", "waiting", "waiting"],
    PipelineStatus.STOPPED:        ["done", "done", "done", "done", "done", "done"],
}


class JourneyStep(BaseModel):
    label: str
    state: Literal["done", "active", "waiting", "rejected"]


def build_journey(status: str) -> List[JourneyStep]:
    states = _JOURNEY_STATES.get(PipelineStatus(status), _JOURNEY_STATES[PipelineStatus.GENERATING])
    return [JourneyStep(label=label, state=state) for label, state in zip(JOURNEY_LABELS, states)]


# ── business persona ─────────────────────────────────────────────────────────
class AskRequest(BaseModel):
    question: str = Field(min_length=3)
    requested_by: str = "Priya"
    requested_by_role: str = "CEO"


class AskResponse(BaseModel):
    request_id: str
    status: str


class DeployStep(BaseModel):
    """One line of the deployment log (also streamed live over SSE on approval)."""

    name: str
    label: str
    status: Literal["waiting", "running", "done", "failed"]
    detail: str = ""
    agent: str = ""


class PipelineStatusResponse(BaseModel):
    request_id: str
    question: str
    status: str
    journey_steps: List[JourneyStep]
    correction_attempts: int = 0
    reviewed_by: Optional[str] = None
    schedule_id: Optional[str] = None
    minutes_ago: int = 0
    rejection_reason: Optional[str] = None
    deploy_steps: List[DeployStep] = Field(default_factory=list)
    reused_from: Optional[str] = None       # the earlier request this one repeats
    reused_question: Optional[str] = None
    narrowed: List[str] = Field(default_factory=list)   # filters applied to that answer
    running: Optional[bool] = None          # is the scheduler keeping it up to date?

    @classmethod
    def from_record(cls, record: PipelineRequest) -> "PipelineStatusResponse":
        return cls(
            request_id=record.id,
            question=record.question,
            status=record.status,
            journey_steps=build_journey(record.status),
            correction_attempts=record.correction_attempts or 0,
            reviewed_by=record.reviewed_by,
            schedule_id=record.schedule_id,
            minutes_ago=record.age_minutes(),
            rejection_reason=record.rejection_reason,
            deploy_steps=[DeployStep(**step) for step in (record.deploy_steps or [])],
            reused_from=record.reused_from,
        )


class HistoryItem(BaseModel):
    request_id: str
    question: str
    status: str
    minutes_ago: int


class HistoryResponse(BaseModel):
    requests: List[HistoryItem]


class LibraryItem(BaseModel):
    """An approved, running answer that every business user can open."""

    request_id: str
    title: str
    question: str
    requested_by: str
    approved_by: Optional[str] = None
    approved_at: Optional[str] = None
    asked_times: int = 1
    any_period: bool = False        # answers any "last N minutes" without a new review
    running: Optional[bool] = None


class LibraryResponse(BaseModel):
    answers: List[LibraryItem]


class Suggestion(BaseModel):
    label: str
    question: str


class SuggestionsResponse(BaseModel):
    suggestions: List[Suggestion]


class AnswerKpi(BaseModel):
    """A headline number computed from the pipeline's result rows."""

    label: str
    value: str
    delta: Optional[str] = None
    direction: Literal["up", "down", "flat"] = "flat"


class AnswerResponse(BaseModel):
    """A live answer: the rows the scheduler wrote, plus headline numbers."""

    request_id: str
    title: str
    subtitle: str
    result_table: Optional[str] = None
    columns: List[str] = Field(default_factory=list)
    rows: List[List[Any]] = Field(default_factory=list)
    kpis: List[AnswerKpi] = Field(default_factory=list)
    row_count: int = 0
    reviewed_by: Optional[str] = None
    is_live: bool = True
    message: Optional[str] = Field(default=None, description="Set when there are no rows yet")


# ── engineer persona ─────────────────────────────────────────────────────────
class ReviewQueueItem(BaseModel):
    request_id: str
    pipeline_name: str
    question: str
    requested_by: str
    requested_by_role: str
    minutes_ago: int
    correction_attempts: int
    asked_times: int = 1


class ReviewQueueResponse(BaseModel):
    total_pending: int
    queue: List[ReviewQueueItem]


class ModelInfo(BaseModel):
    model_name: str
    generation_time_ms: int
    correction_attempts: int


class QuestionCheck(BaseModel):
    ok: bool
    text: str


class ColumnUse(BaseModel):
    name: str
    type: str
    used: bool


class TableUse(BaseModel):
    name: str
    columns: List[ColumnUse] = Field(default_factory=list)


class SimilarPipeline(BaseModel):
    """A running pipeline about the same thing, and how this one differs from it."""

    request_id: str
    pipeline_name: str
    question: str
    approved_by: Optional[str] = None
    only_here: List[str] = Field(default_factory=list)
    only_there: List[str] = Field(default_factory=list)


class ReviewDetailResponse(BaseModel):
    """Everything the engineer needs to judge one generated pipeline."""

    request_id: str
    pipeline_name: str
    question: str
    pipeline_yaml: str
    pipeline_sql: str = ""
    source_tables: List[str] = Field(default_factory=list)
    sink_targets: List[str] = Field(default_factory=list)
    validation_checks: List[str] = Field(default_factory=list)
    validation_errors: List[str] = Field(default_factory=list)
    model_info: ModelInfo
    summary: List[str] = Field(default_factory=list)            # in plain words
    question_checks: List[QuestionCheck] = Field(default_factory=list)
    tables: List[TableUse] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)
    similar: List[SimilarPipeline] = Field(default_factory=list)
    asked_times: int = 1


class EditPipelineRequest(BaseModel):
    pipeline_yaml: str
    edited_by: str = "Arjun"


class EditPipelineResponse(BaseModel):
    valid: bool
    validation_checks: List[str] = Field(default_factory=list)
    validation_errors: List[str] = Field(default_factory=list)
    pipeline_sql: str = ""


class ApproveRequest(BaseModel):
    approved_by: str = "Arjun"


class StopRequest(BaseModel):
    stopped_by: str = "Arjun"


class UseExistingRequest(BaseModel):
    existing_id: str
    approved_by: str = "Arjun"


class RejectRequest(BaseModel):
    rejected_by: str = "Arjun"
    reason: str = "Needs more detail on the time window."


class DeployedPipeline(BaseModel):
    request_id: str
    pipeline_name: str
    schedule_id: Optional[str] = None
    state: str = "RUNNING"
    rows_total: int = 0                     # in the results table
    alerts_sent: int = 0
    requested_by: str
    reviewed_by: Optional[str] = None
    minutes_ago: int = 0
    result_table: Optional[str] = None
    github_commit_sha: Optional[str] = None


class DeployedResponse(BaseModel):
    deployed: List[DeployedPipeline]


# ── monitoring ───────────────────────────────────────────────────────────────
class PipelineRuns(BaseModel):
    """How one scheduled pipeline's runs are going."""

    pipeline_name: str
    request_id: Optional[str] = None
    schedule_id: Optional[str] = None
    last_run_at: Optional[str] = None       # UTC
    last_success_at: Optional[str] = None
    duration_ms: int = 0
    runs: int = 0
    rows_written: int = 0                   # new or changed by the last run
    rows_deleted: int = 0
    rows_total: int = 0                     # matching right now
    total_rows_written: int = 0
    alerts_sent: int = 0
    failures: int = 0                       # runs in a row that failed
    last_error: Optional[str] = None


class SchedulerStatus(BaseModel):
    running: bool = False
    interval_seconds: float = 10
    last_tick_at: Optional[str] = None


class MonitorMetricsResponse(BaseModel):
    active_pipelines: int = 0
    scheduler: SchedulerStatus = Field(default_factory=SchedulerStatus)
    pipelines: List[PipelineRuns] = Field(default_factory=list)


class RunResponse(BaseModel):
    ran: bool                               # False: another run was already going on
    pipeline: PipelineRuns


class ChangeEvent(BaseModel):
    """One recently changed row, as shown in the live event feed."""

    timestamp: str
    table: Optional[str] = None
    change: Literal["new", "changed"]
    summary: str


class EventFeedResponse(BaseModel):
    events: List[ChangeEvent] = Field(default_factory=list)


class ServiceHealth(BaseModel):
    name: str
    connected: bool
    set_up: bool = True                     # Slack and GitHub are optional
    detail: str = ""


class PlatformStatusResponse(BaseModel):
    services: List[ServiceHealth] = Field(default_factory=list)
    active_pipelines: int = 0


class McpToolStatus(BaseModel):
    name: str
    status: Literal["connected", "connecting", "unavailable"]
    tool_count: int = 0
    description: str = ""


class McpStatusResponse(BaseModel):
    tools: List[McpToolStatus] = Field(default_factory=list)
