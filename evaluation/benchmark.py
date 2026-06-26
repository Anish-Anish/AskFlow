"""
Base model against fine-tuned model on the same held-out questions.

Both are asked through the same server, with the same prompt and greedy decoding. The server
says which model it has loaded, so a run cannot be saved under the wrong name.
"""
import asyncio
import copy
import json
from datetime import datetime, timezone
from pathlib import Path

from backend.agents.pipeline_agent import PipelineAuthoringAgent
from backend.core.dependencies import sql_builder, toolbox, validator
from backend.pipeline.spec import Aggregation, FilterStep, Operator, WindowAggregationStep
from backend.services.model_generator import ModelGenerator, pipeline_in, to_current_names
from evaluation import cases, graders, held_out, metrics, store
from evaluation.fitted_data import FittedData
from evaluation.fixtures import SEEDS


class WithExamples(ModelGenerator):
    """Shows solved examples before the question: the usual alternative to fine-tuning."""

    def __init__(self, settings, examples: list):
        super().__init__(settings)
        self._shown = "".join(f"{row['instruction']}\n\n### Response:\n{row['output'].strip()}"
                              f"\n\n### Instruction:\n" for row in examples)

    def _send(self, instruction: str):
        return super()._send(self._shown + instruction)


def current(answer: str):
    """A training answer, cleaned and checked the way the app treats a reply."""
    return validator.validate_yaml(to_current_names(pipeline_in(answer)))


def _compiles(spec) -> bool:
    try:
        sql_builder.build(spec, validator.describe_tables(spec.source.table_names()))
        return True
    except Exception:
        return False


class HeldOutCheck:
    """One held-out question, ready to score any reply to it."""

    def __init__(self, question: dict, data_sets: list):
        self.question, self._data = question, data_sets
        self.reference = current(question["answer"])
        self._rows = None
        if self.reference.valid:
            spec = self.reference.spec
            tables = validator.describe_tables(spec.source.table_names())
            for data in data_sets:
                data.fit(spec, tables)
            self._rows = metrics.reference_rows(self.reference, data_sets)

    @property
    def meaning_can_be_checked(self) -> bool:
        return self._rows is not None

    def score(self, reply_yaml: str) -> dict:
        """Measurements 1 to 6 and 8 for one reply."""
        answer = validator.validate_yaml(reply_yaml)
        spec = answer.spec
        return {
            "yaml": metrics.is_yaml(reply_yaml),
            "format": spec is not None,
            "exact": spec is not None
            and spec.model_dump() == self.reference.spec.model_dump(),
            "components": metrics.compare_components(self.reference.spec, spec),
            "sql": spec is not None and _compiles(spec),
            "meaning": metrics.same_meaning(self.reference, self._rows, answer, self._data)
            if self.meaning_can_be_checked else None,
            "valid_first": answer.valid,
            "errors": answer.errors,
        }


async def ask(agent, check: HeldOutCheck) -> dict:
    """The question through the app's own agent, with its correction loop."""
    question = check.question
    row = {"id": question["id"], "question": question["ask"], "reference": question["answer"]}
    try:
        state = await agent.run(question["ask"])
    except Exception as error:
        return {**row, **check.score(""), "valid_final": False, "seconds": None,
                "output_tokens": None, "corrections": 0, "replies": [],
                "errors": [f"no reply: {str(error)[:200]}"]}
    first = state["replies"][0]
    return {**row, **check.score(first.yaml_text), "valid_final": bool(state.get("valid")),
            "seconds": round(first.generation_time_ms / 1000, 2),
            "output_tokens": first.output_tokens, "corrections": state.get("attempts", 0),
            "replies": [reply.raw_text for reply in state["replies"]]}


def open_data(settings) -> list:
    return [FittedData(settings.postgres_url, settings.postgres_schema, s) for s in SEEDS]


def run(settings, engine, shown: int = 0, limit: int = 0, json_path: str = "") -> int:
    """Score whichever model the server has loaded. Returns the exit code."""
    name = ModelGenerator(settings).server_model() + (f" + {shown} examples" if shown else "")
    generator = (WithExamples(settings, held_out.examples(shown)) if shown
                 else ModelGenerator(settings))
    agent = PipelineAuthoringAgent(settings, generator, validator, toolbox)
    questions, version = held_out.load()
    questions = questions[:limit or None]
    data_sets, rows, skipped = open_data(settings), [], 0
    print(f"Model: {name}. {len(questions)} held-out questions.")
    try:
        for number, question in enumerate(questions, 1):
            check = HeldOutCheck(question, data_sets)
            if check.reference.valid:
                rows.append(asyncio.run(ask(agent, check)))
            else:
                skipped += 1            # the reference itself does not work in this app
            print(f"\r{number}/{len(questions)}", end="", flush=True)
    finally:
        for data in data_sets:
            data.close()
    print(f"\r{len(rows)} scored, {skipped} left out (their reference pipeline is not valid).")
    summary = metrics.summarise(rows)
    summary["decoding"] = {"temperature": settings.model_temperature,
                           "max_new_tokens": settings.model_max_new_tokens}
    right, asked = summary["valid_first"]
    run_id = store.save(engine, store.Run(
        source="benchmark", model_name=name, golden_version=version, total=asked, correct=right,
        score=right / (asked or 1), summary=summary), [_stored(row) for row in rows])
    show({name: summary})
    if json_path:
        Path(json_path).write_text(json.dumps({
            "model": name, "questions": version, "run": run_id,
            "at": datetime.now(timezone.utc).isoformat(), "summary": summary,
            "answers": rows}, indent=2, ensure_ascii=False))
        print(f"Every question, reply and error is in {json_path}")
    print(f"Saved in Postgres as run #{run_id}.")
    return 0


def _stored(row: dict) -> dict:
    kept = ("yaml", "format", "exact", "components", "sql", "meaning", "valid_first",
            "valid_final", "output_tokens")
    return {"case_id": row["id"], "category": "held-out", "question": row["question"],
            "correct": bool(row["valid_first"]), "layers": {name: row[name] for name in kept},
            "problem": (row["errors"] or [None])[0], "flagged": False,
            "corrections": row["corrections"], "replies": row["replies"],
            "generation_ms": int((row["seconds"] or 0) * 1000)}


# ── the report ───────────────────────────────────────────────────────────────
def share(score) -> str:
    right, asked = score
    return f"{right / asked:.1%} ({right}/{asked})" if asked else "not measured"


def _line(label: str, cells) -> None:
    print(f"{label:34}" + "".join(f"{cell:>24}" for cell in cells))


def show(runs: dict) -> None:
    """A table with one column per model."""
    summaries = list(runs.values())
    print()
    _line("", runs)
    for key, label in metrics.SCORES:
        _line(label, [share(s[key]) for s in summaries])
        if key == "exact":
            totals = [[sum(c) for c in zip(*s["components"].values())] or [0, 0]
                      for s in summaries]
            _line("Component accuracy", [share(t) for t in totals])
            for part in dict.fromkeys(p for s in summaries for p in s["components"]):
                _line(f"  {part}", [share(s["components"].get(part, [0, 0]))
                                   for s in summaries])
    for key, label, unit in (("seconds", "Average generation time", " s"),
                             ("output_tokens", "Average output tokens", "")):
        _line(label, ["not measured" if s[key] is None else f"{s[key]}{unit}"
                     for s in summaries])


def compare(engine) -> int:
    """The latest run of each model on the current questions, side by side."""
    _, version = held_out.load()
    latest = sorted(store.latest_by_model(engine, "benchmark", version),
                    key=lambda run: run.model_name)             # base first
    if not latest:
        print("No benchmark run yet. Start the model server, then: ./stack.sh eval benchmark")
        return 2
    conditions = {(run.total, str(run.summary["decoding"])) for run in latest}
    if len(conditions) > 1:
        print("Not comparable: the runs differ in number of questions or decoding.")
        for run in latest:
            print(f"  #{run.id} {run.model_name}: {run.total} questions, "
                  f"{run.summary['decoding']}")
        return 1
    show({run.model_name: run.summary for run in latest})
    golden = [store.previous_run(engine, "model", cases.load()[1], run.model_name)[0]
              for run in latest]
    if any(golden):
        _line("Hand-written questions right",
              [share([run.correct, run.total] if run else [0, 0]) for run in golden])
    if any("judge" in run.summary for run in latest):
        _line("Gemini judge: does what was asked",
              [share(run.summary.get("judge", {}).get("right", [0, 0])) for run in latest])
    return 0


# ── does the scoring itself work? ────────────────────────────────────────────
_NEIGHBOUR = {Operator.LESS_THAN: Operator.LESS_THAN_OR_EQUALS,
              Operator.LESS_THAN_OR_EQUALS: Operator.LESS_THAN,
              Operator.GREATER_THAN: Operator.GREATER_THAN_OR_EQUALS,
              Operator.GREATER_THAN_OR_EQUALS: Operator.GREATER_THAN,
              Operator.EQUALS: Operator.NOT_EQUALS, Operator.NOT_EQUALS: Operator.EQUALS}


def broken(spec):
    """(what was broken, pipeline) for small mistakes a model could make."""
    for number, step in enumerate(spec.transforms):
        if isinstance(step, FilterStep) and step.conditions[0].operator in _NEIGHBOUR \
                and step.conditions[0].value is not None:
            wrong = copy.deepcopy(spec)
            condition = wrong.transforms[number].conditions[0]
            condition.operator = _NEIGHBOUR[condition.operator]
            yield "operator", wrong
        if isinstance(step, WindowAggregationStep):
            wrong = copy.deepcopy(spec)
            first: Aggregation = wrong.transforms[number].aggregations[0]
            first.function = type(first.function)("MAX" if first.function.value != "MAX"
                                                  else "MIN")
            yield "calculation", wrong


def _no_row_on_limit(right, wrong, data_sets) -> bool:
    """
    True when no test row sits exactly on the limit that was changed. "> 15" and ">= 15" then
    give the same rows, so there is no mistake to notice. Happens with calculated limits.
    """
    exact = copy.deepcopy(wrong)
    for before, step in zip(right.transforms, exact.transforms):
        if step != before:
            step.conditions[0].operator = Operator.EQUALS
    result = validator.validate_spec(exact)
    return result.valid and not any(graders.pipeline_rows(result, None, data)
                                    for data in data_sets)


def self_check(settings) -> dict:
    """The reference pipelines must score full marks, and broken ones must not."""
    data_sets = open_data(settings)
    found = {"questions": 0, "full_marks": 0, "meaning_checked": 0, "broken": 0, "caught": 0,
             "missed": [], "same_rows": []}
    try:
        for question in held_out.load()[0]:
            check = HeldOutCheck(question, data_sets)
            if not check.reference.valid:
                continue
            found["questions"] += 1
            found["meaning_checked"] += check.meaning_can_be_checked
            score = check.score(to_current_names(pipeline_in(question["answer"])))
            perfect = (all(score["components"].values()) and score["meaning"] is not False
                       and all(score[k] for k in ("yaml", "format", "exact", "sql",
                                                  "valid_first")))
            found["full_marks"] += perfect
            if not perfect:
                found["missed"].append(f"{question['id']}: the reference lost marks")
            if not check.meaning_can_be_checked:
                continue
            for label, wrong in broken(check.reference.spec):
                answer = validator.validate_spec(wrong)
                noticed = not metrics.same_meaning(check.reference, check._rows, answer,
                                                   data_sets)
                if not noticed and label == "operator" and _no_row_on_limit(
                        check.reference.spec, wrong, data_sets):
                    found["same_rows"].append(question["id"])
                    continue
                found["broken"] += 1
                found["caught"] += noticed
                if not noticed:
                    found["missed"].append(f"{question['id']}: wrong {label} not noticed")
    finally:
        for data in data_sets:
            data.close()
    return found
