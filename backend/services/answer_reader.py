"""
Builds the live answer a business user sees from the rows the scheduler wrote.

The pipeline's results table in Postgres is the source of truth, so an answer is just:
read that table, hand back the columns and rows, and compute a few headline
numbers from them. Nothing is invented — every KPI is derived from real rows.

Agent actions go through MCP; this is a plain read on the request path, so it calls
the results store directly and stays fast.
"""
import logging
from typing import Any, List, Set

from backend.api.models import AnswerKpi, AnswerResponse
from backend.core.database import PipelineRequest
from backend.pipeline import rolling
from backend.pipeline.spec import SlackSink, parse_pipeline_yaml
from backend.services.stack_clients import ResultsStore, StackError

logger = logging.getLogger(__name__)

_MAX_ROWS = 50
_MAX_KPI_COLUMNS = 3


class AnswerReader:
    """Reads a pipeline's results and shapes them for the answer card."""

    def __init__(self, results_store: ResultsStore):
        self._results_store = results_store

    def read_answer(self, record: PipelineRequest) -> AnswerResponse:
        answer = AnswerResponse(
            request_id=record.id,
            title=_title_for(record),
            subtitle="",
            result_table=record.result_table,
            reviewed_by=record.reviewed_by,
            is_live=record.status == "live",
        )

        spec = _spec_of(record)
        if not record.result_table:
            answer.subtitle = "This request is an alert, not a report."
            slack = spec and any(isinstance(sink, SlackSink) for sink in spec.sink)
            answer.message = ("A Slack message is sent when this happens." if slack else
                              "Only Slack alerts are sent, so nothing will arrive for this one.")
            return answer

        plan = rolling.answer_columns(spec) if spec and record.period_minutes else None
        view = record.narrowing or {}       # "only the South", "top 3": applied to the rows
        extra = {"narrowed": view} if view else {}
        shown = " · ".join(view.get("words", []))
        try:
            if plan:
                groups, totals = plan
                result = self._results_store.fetch_rolling(
                    record.result_table, groups, totals, record.period_minutes, _MAX_ROWS,
                    **extra)
                measures = {name.lower() for name, how in totals if how == "sum"}
            else:
                result = self._results_store.fetch_rows(record.result_table, _MAX_ROWS, **extra)
                measures = rolling.measure_columns(spec) if spec else set()
        except StackError as error:
            logger.warning("could not read %s: %s", record.result_table, error)
            answer.subtitle = f"Reading {record.result_table}"
            answer.message = f"The results table could not be read right now ({error.message})."
            return answer

        answer.columns = result["columns"]
        answer.rows = result["rows"]
        answer.row_count = len(result["rows"])
        answer.kpis = build_kpis(result["columns"], result["rows"], measures)
        rows_text = f"{answer.row_count} row{'s' if answer.row_count != 1 else ''}"
        if plan:
            period = rolling.period_words(record.period_minutes)
            source = f"The last {period}"
            empty = f"Nothing has happened in the last {period} yet."
        else:
            source = f"Live from {record.result_table}"
            empty = "The pipeline is running but has not produced rows yet."
        answer.subtitle = " · ".join(part for part in (source, shown, rows_text) if part)
        if not answer.rows:
            answer.message = f"Nothing matches right now: {shown}." if shown else empty
        return answer


def build_kpis(columns: List[str], rows: List[List[Any]], measures: Set[str]) -> List[AnswerKpi]:
    """
    Headline numbers straight from the result rows: how many there are, then the total of
    each sum or count (up to three). Ids, dates and averages are never added up.
    """
    kpis = [AnswerKpi(label="Rows", value=f"{len(rows):,}")]
    for index, column_name in enumerate(columns):
        if len(kpis) > _MAX_KPI_COLUMNS:
            break
        if column_name.lower() not in measures:
            continue
        numbers = [row[index] for row in rows if isinstance(row[index], (int, float))]
        if numbers:
            name = column_name.lower().replace("_", " ").removeprefix("total ")
            kpis.append(AnswerKpi(label=f"Total {name}", value=format_number(sum(numbers))))
    return kpis


def _spec_of(record: PipelineRequest):
    try:
        return parse_pipeline_yaml(record.pipeline_yaml or "")
    except Exception:
        return None


def format_number(value: float) -> str:
    """Compact Indian-style formatting: 1.2L / 12.3K / 1,234."""
    if abs(value) >= 100_000:
        return f"{value / 100_000:.1f}L"
    if abs(value) >= 1_000:
        return f"{value / 1_000:.1f}K"
    return f"{value:,.0f}" if float(value).is_integer() else f"{value:,.2f}"


def _title_for(record: PipelineRequest) -> str:
    name = (record.pipeline_name or "").replace("_", " ").strip()
    return name.title() if name else (record.question[:70] or "Your answer")
