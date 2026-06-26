"""
Ten measurements of a model that writes pipelines, from "is it YAML" to "is it right".

     1  YAML parsing            the reply loads as YAML
     2  pipeline format         it fits the app's own Pydantic models
     3  exact match             it equals the reference pipeline, names and all (very strict)
     4  components              each part on its own: tables, filters, windows, output ...
     5  Postgres SQL            the app can turn it into Postgres SQL
     6  meaning                 it returns the same rows as the reference, to the same kind of
                                output, on test data made to fit the question
     7  generation time         seconds for the first reply
     8  valid on first try      it passes every check in PipelineValidator
     9  valid after correction  the same, after the app has sent the errors back
    10  output tokens           length of the first reply

1 to 8 and 10 look only at the model's first reply, so the app's correction loop never
flatters the model. 9 is the model and the app together.
"""
import statistics
from collections import Counter

import yaml

from backend.pipeline.spec import (
    AntiJoinStep, FilterStep, PipelineSpec, SessionWindowStep, StreamJoinStep,
    WindowAggregationStep,
)
from evaluation import graders

SCORES = (                                  # name in the results, words for the report
    ("yaml", "YAML parsing"), ("format", "Pipeline format (Pydantic)"),
    ("exact", "Exact structural match"), ("sql", "Postgres SQL compilation"),
    ("meaning", "Semantic correctness"), ("valid_first", "Valid on first attempt"),
    ("valid_final", "Valid after self-correction"),
)
_SECONDS = {"SECONDS": 1, "MINUTES": 60, "HOURS": 3600, "DAYS": 86400}


def is_yaml(text: str) -> bool:
    try:
        return isinstance(yaml.safe_load(text), dict)
    except yaml.YAMLError:
        return False


# ── 4: the parts of a pipeline ───────────────────────────────────────────────
def _text(value) -> str:
    """5, 5.0 and "5" are the same filter value."""
    try:
        return f"{float(value):g}"
    except (TypeError, ValueError):
        return str(value)


def _destination(sink) -> str:
    for name in ("channel", "table_name", "key_template", "to_field", "to", "template_id"):
        if getattr(sink, name, None):
            return str(getattr(sink, name))
    return ""


def _length(window) -> tuple:
    unit = _SECONDS[window.unit.value]
    slide_unit = _SECONDS[window.slide_unit.value] if window.slide_unit else unit
    return (window.type.value, (window.size or window.gap or 0) * unit,
            (window.slide or 0) * slide_unit)


def components(spec: PipelineSpec) -> dict:
    """{part: what the pipeline says there}. Order and step names do not matter."""
    steps = spec.transforms
    filters = [c for s in steps if isinstance(s, FilterStep) for c in s.conditions]
    windows = [s for s in steps if isinstance(s, WindowAggregationStep)]
    joins = [s for s in steps if isinstance(s, (StreamJoinStep, AntiJoinStep))]
    sessions = [("SESSION", s.gap * _SECONDS[s.gap_unit.value], 0)
                for s in steps if isinstance(s, SessionWindowStep)]
    parts = {
        "source tables": [t.table for t in spec.source.tables],
        "primary keys": [(t.table, t.primary_key) for t in spec.source.tables],
        "step types": [s.type for s in steps],
        "filter field and operator": [(c.field, c.operator.value) for c in filters],
        "filter value": [(c.field, _text(c.expression or c.field_ref or c.values or c.value))
                         for c in filters],
        "window type and length": [_length(s.window) for s in windows] + sessions,
        "aggregation": [(a.function.value, a.field) for s in windows for a in s.aggregations],
        "group by": [column for s in windows for column in s.group_by],
        "join keys": [(s.join_key.left, s.join_key.right) for s in joins],
        "sink type": [s.type for s in spec.sink],
        "sink destination": [_destination(s) for s in spec.sink],
    }
    return {name: Counter(found) for name, found in parts.items()}


def compare_components(reference: PipelineSpec, answer) -> dict:
    """{part: right or wrong}, leaving out parts that neither pipeline has."""
    wanted = components(reference)
    given = components(answer) if answer else {}
    return {name: bool(answer) and wanted[name] == given[name]
            for name in wanted if wanted[name] or given.get(name)}


# ── 6: the same rows ─────────────────────────────────────────────────────────
def _same_answer(wanted: list, given: list) -> bool:
    """The same rows in any order; the answer may have extra or renamed columns."""
    if Counter(map(str, wanted)) == Counter(map(str, given)):
        return True
    if not given:
        return False
    contents = lambda column: tuple(sorted(str(graders.plain(value)) for value in column))
    useful = [c for c in zip(*wanted) if any(value is not None for value in c)]
    missing = Counter(map(contents, useful)) - Counter(map(contents, zip(*given)))
    # equal columns are compared once: which of them is which cannot be told apart
    return not missing and graders.same_rows(list(zip(*dict.fromkeys(useful))), given)


def reference_rows(result, data_sets):
    """What the correct pipeline returns on each data set, or None if it cannot be checked."""
    try:
        found = [graders.pipeline_rows(result, None, data) for data in data_sets]
    except Exception:
        return None                 # sample rows do not cover every kind of pipeline
    return found if all(found) else None


def same_meaning(reference, wanted: list, answer, data_sets) -> bool:
    kinds = lambda result: {sink.type for sink in result.spec.sink}
    if not answer.valid or kinds(answer) != kinds(reference):
        return False
    try:
        for rows, data in zip(wanted, data_sets):
            if not _same_answer(rows, graders.pipeline_rows(answer, None, data)):
                return False
    except Exception:
        return False
    return True


# ── all of it together ───────────────────────────────────────────────────────
def summarise(rows: list) -> dict:
    """Totals for a run. Every score is [right, asked]; None means it was not measured."""
    summary = {}
    for name, _ in SCORES:
        seen = [row[name] for row in rows if row[name] is not None]
        summary[name] = [sum(seen), len(seen)]
    parts = {}
    for row in rows:
        for name, right in row["components"].items():
            total = parts.setdefault(name, [0, 0])
            total[0] += right
            total[1] += 1
    summary["components"] = parts
    times = [row["seconds"] for row in rows if row["seconds"] is not None]
    tokens = [row["output_tokens"] for row in rows if row["output_tokens"] is not None]
    summary["seconds"] = round(statistics.mean(times), 2) if times else None
    summary["output_tokens"] = round(statistics.mean(tokens)) if tokens else None
    return summary
