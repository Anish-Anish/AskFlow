"""
The agent that takes an approved pipeline live (LangGraph).

Runs once the engineer clicks approve, one node per real action, every action
performed through an MCP server:

    commit_to_github -> create_result_table -> start_schedule -> notify_requester

`start_schedule` registers the pipeline with the scheduler. The result table is created first,
so that a clash with an existing table stops the deployment instead of failing on every run.

Each node appends a DeployStep to the state, and `deploy()` yields those steps as they
complete, so the engineer sees the deployment log fill in live over SSE.

If a node fails the graph stops there and the last step is marked failed — nothing
downstream runs, so a pipeline is never reported live when registering it failed.
"""
import json
import logging
from typing import Any, AsyncIterator, Dict, List, Optional

from langgraph.graph import END, StateGraph
from typing_extensions import TypedDict

from backend.api.models import DeployStep
from backend.pipeline.spec import PipelineSpec
from backend.pipeline.postgres_sql import BuiltPipeline
from backend.services import notices

logger = logging.getLogger(__name__)


class DeploymentState(TypedDict, total=False):
    request_id: str
    pipeline_name: str
    pipeline_yaml: str
    question: str
    asked_by: List[str]
    approved_by: str
    result_table: Optional[str]
    result_tables: List[Dict[str, Any]]

    # filled in as the graph runs
    steps: List[Dict[str, Any]]
    failed: bool


class PipelineDeploymentAgent:
    """Builds and runs the deployment graph."""

    def __init__(self, toolbox) -> None:
        self._toolbox = toolbox
        self._graph = self._build_graph()

    async def deploy(self, request_id: str, spec: PipelineSpec, pipeline_yaml: str,
                     built: BuiltPipeline, question: str, asked_by: List[str],
                     approved_by: str) -> AsyncIterator[DeployStep]:
        """Run the deployment, yielding each step as it finishes."""
        initial: DeploymentState = {
            "request_id": request_id,
            "pipeline_name": spec.name,
            "pipeline_yaml": pipeline_yaml,
            "question": question,
            "asked_by": asked_by,
            "approved_by": approved_by,
            "result_table": built.result_table,
            "result_tables": [table.model_dump() for table in built.result_tables],
            "steps": [],
            "failed": False,
        }
        async for update in self._graph.astream(initial):
            for node_state in update.values():
                for step in node_state.get("steps", []):
                    yield DeployStep(**step)

    # ── graph ────────────────────────────────────────────────────────────────
    def _build_graph(self):
        graph = StateGraph(DeploymentState)
        order = ["commit_to_github", "create_result_table", "start_schedule",
                 "notify_requester"]
        graph.add_node("commit_to_github", self._commit_to_github)
        graph.add_node("create_result_table", self._create_result_table)
        graph.add_node("start_schedule", self._start_schedule)
        graph.add_node("notify_requester", self._notify_requester)

        graph.set_entry_point(order[0])
        for current, following in zip(order, order[1:]):
            graph.add_conditional_edges(current, self._continue_or_stop,
                                        {"continue": following, "stop": END})
        graph.add_edge(order[-1], END)
        return graph.compile()

    @staticmethod
    def _continue_or_stop(state: DeploymentState) -> str:
        return "stop" if state.get("failed") else "continue"

    # ── nodes ────────────────────────────────────────────────────────────────
    async def _commit_to_github(self, state: DeploymentState) -> Dict[str, Any]:
        return await self._run_step(
            state, name="commit_to_github", agent="git_commit_agent",
            label="Committing pipeline to GitHub…",
            action=lambda: self._toolbox.call_tool(
                "commit_pipeline_yaml",
                pipeline_name=state["pipeline_name"],
                pipeline_yaml=state["pipeline_yaml"],
                message=f"Add pipeline {state['pipeline_name']} "
                        f"(approved by {state['approved_by']})"),
            describe=lambda result: (f"commit {_field(result, 'short_sha')}"
                                     if _field(result, 'short_sha')
                                     else "skipped (GitHub is not set up)"))

    async def _create_result_table(self, state: DeploymentState) -> Dict[str, Any]:
        result_table = state.get("result_table")
        if not result_table:
            return _completed_step(state, name="create_result_table", agent="deploy_agent",
                                   label="Preparing the sink…",
                                   detail="no results table — results are delivered directly")
        return await self._run_step(
            state, name="create_result_table", agent="deploy_agent",
            label="Creating the results table in Postgres…",
            action=lambda: self._toolbox.call_tool("ensure_result_tables",
                                                   tables=state["result_tables"]),
            describe=lambda result: f"{result_table} ready")

    async def _start_schedule(self, state: DeploymentState) -> Dict[str, Any]:
        return await self._run_step(
            state, name="start_schedule", agent="deploy_agent",
            label="Registering the pipeline with the scheduler…",
            action=lambda: self._toolbox.call_tool(
                "register_pipeline", request_id=state["request_id"],
                pipeline_name=state["pipeline_name"], pipeline_yaml=state["pipeline_yaml"]),
            describe=lambda result: f"schedule {_field(result, 'schedule_id')} · runs every "
                                    f"{_number(result, 'interval_seconds')} s")

    async def _notify_requester(self, state: DeploymentState) -> Dict[str, Any]:
        message = notices.approved(state["question"], state["asked_by"], state["approved_by"],
                                   state["request_id"])
        return await self._run_step(
            state, name="notify_requester", optional=True, agent="notify_agent",
            label="Telling the business user on Slack…",
            action=lambda: self._toolbox.call_tool(
                "send_slack_message", audience="business", message=message),
            describe=lambda result: (f"sent to {' and '.join(state['asked_by'])}"
                                     if _accepted(result) else "not sent (Slack is not set up)"))

    # ── shared node behaviour ────────────────────────────────────────────────
    async def _run_step(self, state: DeploymentState, name: str, agent: str, label: str,
                        action, describe, optional: bool = False) -> Dict[str, Any]:
        """
        Run one MCP action and record it as a DeployStep, failing the graph on error.
        An optional step (a notice about a job that is already running) never fails it.
        """
        try:
            result = await action()
        except Exception as error:
            logger.exception("deployment step %s failed", name)
            return {"failed": not optional, "steps": [DeployStep(
                name=name, label=label, status="done" if optional else "failed",
                detail=("not sent: " if optional else "") + str(error)[:600],
                agent=agent).model_dump()]}

        step = DeployStep(name=name, label=label, status="done",
                          detail=describe(result), agent=agent)
        return {"steps": [step.model_dump()]}


# ── helpers for reading MCP tool results ─────────────────────────────────────
def _decode(result: Any) -> Any:
    """MCP tools return JSON text; give back the decoded value when possible."""
    if isinstance(result, list) and result and isinstance(result[0], dict) and "text" in result[0]:
        result = result[0]["text"]                       # a list of content blocks
    if isinstance(result, str):
        try:
            return json.loads(result)
        except ValueError:
            return result
    return result


def _accepted(result: Any) -> bool:
    return str(_decode(result)).lower() == "true"


def _field(result: Any, key: str) -> str:
    decoded = _decode(result)
    return str(decoded.get(key, "")) if isinstance(decoded, dict) else str(decoded)


def _number(result: Any, key: str) -> str:
    value = _field(result, key)
    return value[:-2] if value.endswith(".0") else value


def schedule_id_in(step: Optional[DeployStep]) -> Optional[str]:
    """The schedule id in a finished registration step's detail."""
    words = step.detail.split() if step and step.status == "done" else []
    return words[1] if len(words) > 1 and words[0] == "schedule" else None


def _completed_step(state: DeploymentState, name: str, agent: str, label: str,
                    detail: str) -> Dict[str, Any]:
    return {"steps": [DeployStep(name=name, label=label, status="done",
                                 detail=detail, agent=agent).model_dump()]}
