"""
What a pipeline does, independent of how it was asked for or how its steps are named.

Two questions worded differently often become the same pipeline with different names.
Comparing what the pipelines do (tables, filters, grouping, time window, calculations)
catches that. The same reading is used to explain a pipeline to the engineer in plain
words and to check it against the question. Nothing here asks the AI.
"""
import hashlib
import json
import re
from typing import Any, Dict, List

from backend.pipeline.spec import (
    AllColumnsFrom, AntiJoinStep, DeduplicationStep, EmailSink, FilterStep, MapStep,
    NotificationSink, PipelineSpec, PostgresWriteSink, RedisSink, ResultTableSink,
    SessionWindowStep, SlackSink, StreamJoinStep, TimeUnit, TopNStep, WindowAggregationStep,
    WindowType,
)
from backend.pipeline.postgres_sql import is_predicate
from backend.pipeline.rolling import in_digits, period_words
from backend.services.alerts import webhook_for
from backend.services.stack_clients import PostgresTable

_UNIT_MINUTES = {TimeUnit.SECONDS: 1 / 60, TimeUnit.MINUTES: 1,
                 TimeUnit.HOURS: 60, TimeUnit.DAYS: 1440}
_ONE_VALUE = {"IN": "EQUALS", "NOT_IN": "NOT_EQUALS"}


# ── the meaning of a pipeline ────────────────────────────────────────────────
def sql_text(value: Any) -> str:
    """SQL text without the differences that do not matter (quoted data keeps its case)."""
    parts = re.split(r"('(?:[^']|'')*')", str(value).replace("`", ""))
    return "".join(part if part.startswith("'") else re.sub(r"\s+", " ", part).lower()
                   for part in parts).strip()


def _value(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, list):
        return sorted((_value(item) for item in value), key=repr)
    return str(value)


def _comparison(condition) -> list:
    """[operator, value]. A list of one value is the same as that value."""
    operator, value = condition.operator.value, condition.value
    if operator in _ONE_VALUE:
        value = condition.values if condition.values is not None else condition.value
        if isinstance(value, list) and len(value) == 1:
            operator, value = _ONE_VALUE[operator], value[0]
    return [operator, _value(value)]


def _minutes(size, unit: TimeUnit) -> float:
    return round((size or 0) * _UNIT_MINUTES[unit], 4)


def _canonical(spec: PipelineSpec) -> list:
    """One tree per sink, from the sink back to the tables. Step ids and aliases drop out."""
    steps = {step.id: step for step in spec.transforms}
    aliases: Dict[str, str] = {}          # a made-up column name -> what it really is

    def field(name: str) -> str:
        return aliases.get(sql_text(name), sql_text(name))

    def expression(sql: str) -> str:
        result = sql_text(sql)
        for alias, meaning in list(aliases.items()):
            result = re.sub(rf"\b{re.escape(alias)}\b", lambda _: meaning, result)
        return result

    def joined_columns(step: StreamJoinStep) -> list:
        """
        [side, column] in the order written. The side matters because both tables may have
        a "status"; the order because the first of two equal names is the one that is kept.
        """
        columns = []
        for item in step.output_fields:
            relation, name = ((item.all_from, "*") if isinstance(item, AllColumnsFrom)
                              else str(item).rpartition(".")[::2])
            side = {step.left: "left", step.right: "right"}.get(relation, relation)
            columns.append([side, field(name)])
        return columns

    def node(ref: str, seen: tuple = ()):
        step = steps.get(ref)
        if step is None or ref in seen:
            return {"table": ref}
        inside = seen + (ref,)
        if isinstance(step, (StreamJoinStep, AntiJoinStep)):
            left, right = node(step.left, inside), node(step.right, inside)
            keys = [field(step.join_key.left), field(step.join_key.right)]
            if isinstance(step, AntiJoinStep):
                bound = step.time_constraint
                return {"not_in": [left, right], "keys": keys,
                        "within": [field(bound.left_field), field(bound.right_field),
                                   bound.window_minutes] if bound else None}
            return {"join": step.join_type.upper(), "of": [left, right], "keys": keys,
                    "columns": joined_columns(step)}

        source = node(step.source, inside)
        if isinstance(step, FilterStep):
            conditions = [[field(c.field), *_comparison(c),
                           field(c.field_ref) if c.field_ref else None,
                           expression(c.expression) if c.expression else None]
                          for c in step.conditions]
            joined_by = [c.logical_operator.upper() for c in step.conditions[1:]]
            if "OR" in joined_by:
                return {"keep either": conditions, "joined by": joined_by, "of": source}
            if "keep" in source:            # two filters in a row are one filter
                conditions, source = conditions + source["keep"], source["of"]
            return {"keep": sorted(conditions, key=repr), "of": source}
        if isinstance(step, MapStep):
            added = []
            for computed in step.computed_fields:
                meaning = f"({expression(computed.expression)})"
                aliases[sql_text(computed.alias)] = meaning
                added.append(meaning)
            return {"add": sorted(added), "of": source}
        if isinstance(step, WindowAggregationStep):
            window = step.window
            groups = sorted(field(name) for name in step.group_by)
            totals = []
            for item in step.aggregations:
                total = [item.function.value, field(item.field),
                         expression(item.condition) if item.condition else None]
                totals.append(total)
                only = f" if {total[2]}" if total[2] else ""
                aliases[sql_text(item.alias)] = f"{total[0].lower()}({total[1]}{only})"
            return {"window": [window.type.value, _minutes(window.size, window.unit),
                               _minutes(window.slide, window.slide_unit or window.unit),
                               _minutes(window.gap, window.unit)],
                    "time": field(window.watermark_field) if window.watermark_field else None,
                    "per": groups, "totals": sorted(totals, key=repr), "of": source}
        if isinstance(step, SessionWindowStep):
            return {"session": sorted(field(key) for key in step.session_key),
                    "time": field(step.watermark_field) if step.watermark_field else None,
                    "gap": _minutes(step.gap, step.gap_unit), "of": source}
        if isinstance(step, DeduplicationStep):
            return {"first_per": sorted(field(key) for key in step.key), "of": source}
        if isinstance(step, TopNStep):
            return {"top": step.n, "by": field(step.order_by), "order": step.order.upper(),
                    "of": source}
        return {"other": step.type, "of": source}

    def sink_node(sink) -> dict:
        tree = node(sink.source)
        if isinstance(sink, ResultTableSink):
            return {"save": sink.write_mode.value, "key": sorted(sink.upsert_key or []), "of": tree}
        if isinstance(sink, PostgresWriteSink):
            return {"write": sink.table.lower(), "map": sorted(sink.fields_mapping.items()),
                    "of": tree}
        target = (getattr(sink, "channel", None) or getattr(sink, "key_template", None)
                  or getattr(sink, "to_field", None) or sorted(getattr(sink, "to", [])))
        return {"alert": sink.type, "to": target, "of": tree}

    return sorted((sink_node(sink) for sink in spec.sink),
                  key=lambda item: json.dumps(item, sort_keys=True, default=str))


def _digest(data: Any) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()


def fingerprint(spec: PipelineSpec) -> str:
    """Equal for two pipelines that give the same result."""
    return _digest(_canonical(spec))


def shape(spec: PipelineSpec) -> str:
    """Equal for two pipelines about the same thing, e.g. differing only in a time period."""
    totals, groups, filtered = set(), set(), set()
    for step in spec.transforms:
        if isinstance(step, WindowAggregationStep):
            totals |= {(a.function.value, a.field.lower()) for a in step.aggregations}
            groups |= {name.lower() for name in step.group_by}
        if isinstance(step, FilterStep):
            filtered |= {c.field.lower() for c in step.conditions}
    about = [sorted(spec.source.table_names()), sorted(totals), sorted(groups)]
    if not totals:
        about.append(sorted(filtered))
    return _digest(about)


# ── in plain words ───────────────────────────────────────────────────────────
_OPERATORS = {
    "EQUALS": "is", "NOT_EQUALS": "is not", "GREATER_THAN": "is more than",
    "GREATER_THAN_OR_EQUALS": "is at least", "LESS_THAN": "is less than",
    "LESS_THAN_OR_EQUALS": "is at most", "LIKE": "looks like", "IN": "is one of",
    "NOT_IN": "is not one of", "IS_NULL": "is empty", "IS_NOT_NULL": "is filled in",
}
_TOTALS = {
    "COUNT": "count {0}", "COUNT_DISTINCT": "count different {0}", "SUM": "add up {0}",
    "AVG": "average {0}", "MIN": "lowest {0}", "MAX": "highest {0}", "LAST": "latest {0}",
}


def _words(name: Any) -> str:
    return str(name).replace("_", " ")


def _duration(size, unit: TimeUnit) -> str:
    word = unit.value.lower().rstrip("s")
    return f"{size} {word}{'' if size == 1 else 's'}"


def condition_words(condition) -> str:
    if condition.expression and is_predicate(condition.expression):
        return condition.expression
    operator = condition.operator.value
    text = f"{_words(condition.field)} {_OPERATORS.get(operator, operator.lower())}"
    if operator in ("IS_NULL", "IS_NOT_NULL"):
        return text
    if condition.field_ref:
        return f"{text} {_words(condition.field_ref)}"
    if condition.expression:
        return f"{text} {condition.expression}"
    value = condition.values if condition.values is not None else condition.value
    if isinstance(value, (list, tuple)):
        return f"{text} {', '.join(map(str, value))}"
    return f"{text} {value}"


def _step_line(step) -> str:
    if isinstance(step, FilterStep):
        joined = condition_words(step.conditions[0])
        for condition in step.conditions[1:]:
            joined += f" {condition.logical_operator.lower()} {condition_words(condition)}"
        return f"Keep only rows where {joined}"
    if isinstance(step, MapStep):
        return "Work out " + ", ".join(f"{_words(c.alias)} = {c.expression}"
                                       for c in step.computed_fields)
    if isinstance(step, StreamJoinStep):
        return (f"Combine {_words(step.left)} with {_words(step.right)} "
                f"by {_words(step.join_key.left)}")
    if isinstance(step, AntiJoinStep):
        within = (f" within {step.time_constraint.window_minutes} minutes"
                  if step.time_constraint else "")
        return (f"Keep {_words(step.left)} that have no matching {_words(step.right)}{within}, "
                f"by {_words(step.join_key.left)}")
    if isinstance(step, WindowAggregationStep):
        window = step.window
        if window.type == WindowType.TUMBLING:
            when = f"Every {_duration(window.size, window.unit)}"
        elif window.type == WindowType.SLIDING:
            when = (f"Over the last {_duration(window.size, window.unit)}, updated every "
                    f"{_duration(window.slide, window.slide_unit or window.unit)}")
        else:
            when = f"For each burst of activity (ends after {_duration(window.gap, window.unit)})"
        group = (" for each " + " and ".join(map(_words, step.group_by))) if step.group_by else ""
        totals = ", ".join(
            f"count {_words(a.field)} where {a.condition}" if a.function.value == "COUNT_IF"
            else _TOTALS.get(a.function.value, a.function.value.lower() + " of {0}")
            .format(_words(a.field)) for a in step.aggregations)
        return f"{when}{group}: {totals}"
    if isinstance(step, SessionWindowStep):
        return (f"Group activity by {', '.join(map(_words, step.session_key))}; a session ends "
                f"after {_duration(step.gap, step.gap_unit)} of silence")
    if isinstance(step, DeduplicationStep):
        return f"Keep one row for each {' and '.join(map(_words, step.key))}"
    if isinstance(step, TopNStep):
        best = "top" if step.order.upper() == "DESC" else "bottom"
        return f"Keep the {best} {step.n} by {_words(step.order_by)}"
    return _words(step.type)


def describe(spec: PipelineSpec, results_schema: str, period: int = None,
             view: dict = None) -> List[str]:
    """The pipeline as a short list of sentences, for a person to compare with the question."""
    lines = [f"Read {', '.join(spec.source.table_names())}"]
    lines += [_step_line(step) for step in spec.transforms]
    for sink in spec.sink:
        if isinstance(sink, ResultTableSink):
            lines.append(f"Save the result to {results_schema}.{sink.table_name}")
        elif isinstance(sink, PostgresWriteSink):
            lines.append(f"Write back into the store table {sink.table}")
        elif isinstance(sink, SlackSink):
            lines.append(f"Alert the Slack channel {sink.channel}")
        elif isinstance(sink, EmailSink):
            lines.append(f"Email {', '.join(sink.to) or _words(sink.to_field)}")
        elif isinstance(sink, RedisSink):
            lines.append(f"Put values in Redis under {sink.key_template}")
        else:
            lines.append(f"Send a {sink.channel.lower()} notification")
    if period:
        lines.append(f"The answer adds up the last {period_words(period)}")
    if view and view.get("words"):
        lines.append(f"The answer shows only: {', '.join(view['words'])}")
    return lines


def warnings(spec: PipelineSpec, settings=None) -> List[str]:
    found = []
    for sink in spec.sink:
        if isinstance(sink, EmailSink):
            found.append("Email is not sent, only Slack is. Change this sink to Slack.")
        elif isinstance(sink, NotificationSink):
            found.append("Push notifications are not sent, only Slack is. Change this sink to Slack.")
        elif isinstance(sink, RedisSink):
            found.append("Redis is not connected, so nothing is written there.")
        elif isinstance(sink, SlackSink) and settings and not webhook_for(sink, settings):
            found.append("No Slack webhook is set (SLACK_WEBHOOK_URL), so this alert will not arrive.")
    for sink in spec.sink:
        if isinstance(sink, PostgresWriteSink):
            found.append(f"This writes into your store table '{sink.table}'. Check it carefully.")
    for table in spec.source.tables:
        ignored = (table.model_extra or {}).get("partition_filter")
        if ignored:
            found.append(f"The condition “{ignored}” on {table.table} is not applied. "
                         f"Add it as a filter step if it matters.")
    return found


# ── does it match the question? ──────────────────────────────────────────────
_UNITS = {"second": 1 / 60, "sec": 1 / 60, "minute": 1, "min": 1, "hour": 60, "hr": 60,
          "day": 1440, "week": 10080, "month": 43200}
DURATION = re.compile(r"(\d+)[\s-]*(second|sec|minute|min|hour|hr|day|week|month)s?\b", re.I)
_PHRASES = {r"hourly|per hour|this hour|last hour|an hour": 60, r"daily|per day|today": 1440,
            r"weekly|per week|this week": 10080, r"per minute|last minute": 1}
_NUMBER = re.compile(r"(?<![\w.])\d[\d,]*(?:\.\d+)?(?![\w.])")


def _duration_words(minutes: float) -> str:
    for size, word in ((10080, "week"), (1440, "day"), (60, "hour"), (1, "minute")):
        if minutes >= size and minutes % size == 0:
            count = int(minutes // size)
            return f"{count} {word}{'' if count == 1 else 's'}"
    return f"{round(minutes * 60)} seconds"


def _pipeline_numbers(spec: PipelineSpec) -> set:
    texts: List[str] = []
    for step in spec.transforms:
        if isinstance(step, FilterStep):
            for condition in step.conditions:
                texts += [str(v) for v in (condition.values or [condition.value])
                          if v is not None]
                texts.append(condition.expression or "")
        elif isinstance(step, MapStep):
            texts += [computed.expression for computed in step.computed_fields]
        elif isinstance(step, WindowAggregationStep):
            texts += [a.condition or "" for a in step.aggregations]
        elif isinstance(step, TopNStep):
            texts.append(str(step.n))
    return {float(n.replace(",", "")) for text in texts for n in _NUMBER.findall(text)}


def _pipeline_periods(spec: PipelineSpec) -> set:
    found = set()
    for step in spec.transforms:
        if isinstance(step, WindowAggregationStep):
            window = step.window
            for size, unit in ((window.size, window.unit), (window.gap, window.unit),
                               (window.slide, window.slide_unit or window.unit)):
                if size:
                    found.add(_minutes(size, unit))
        elif isinstance(step, SessionWindowStep):
            found.add(_minutes(step.gap, step.gap_unit))
        elif isinstance(step, AntiJoinStep) and step.time_constraint:
            found.add(float(step.time_constraint.window_minutes))
    return found


def question_checks(question: str, spec: PipelineSpec, period: int = None,
                    view: dict = None) -> List[dict]:
    """Are the time period and numbers in the question really used by the pipeline?"""
    numbers, periods = _pipeline_numbers(spec), _pipeline_periods(spec)
    if period:                          # the answer adds up one-minute totals over it
        periods = {float(period)}
    if view and view.get("top"):      # a "top N" applied to the rows as they are read
        numbers.add(float(view["top"][2]))
    question = in_digits(question)
    asked, rest = [], question
    for match in DURATION.finditer(question):
        count = int(match.group(1))
        asked.append((count * _UNITS[match.group(2).lower()], float(count)))
        rest = rest.replace(match.group(0), " ")
    for pattern, minutes in _PHRASES.items():
        if re.search(rf"\b(?:{pattern})\b", rest, re.I):
            asked.append((minutes, None))

    checks = []
    for minutes, count in asked:
        used = minutes in periods or (count is not None and count in numbers)
        checks.append({"ok": used, "kind": "period", "text": (
            f"Time period “{_duration_words(minutes)}” is used" if used else
            f"You asked about {_duration_words(minutes)}, but the pipeline does not use it")})
    if not asked and periods:
        used = ", ".join(_duration_words(p) for p in sorted(periods))
        checks.append({"ok": False, "kind": "no_period",
                       "text": f"The question gives no time period; the pipeline uses {used}"})
    for text in dict.fromkeys(_NUMBER.findall(rest)):
        used = float(text.replace(",", "")) in numbers
        checks.append({"ok": used, "kind": "number", "text": (
            f"Number {text} is used" if used else
            f"Number {text} is in the question but not in the pipeline")})
    return checks


# ── which columns it touches ─────────────────────────────────────────────────
def columns_used(spec: PipelineSpec, tables: Dict[str, PostgresTable]) -> List[dict]:
    """Each source table with all its columns, marking the ones the pipeline uses."""
    texts = [table.primary_key for table in spec.source.tables]
    for step in spec.transforms:
        data = step.model_dump(exclude={"id", "type", "source", "left", "right"})
        texts.append(json.dumps(data, default=str))
    used = {word.lower() for text in texts for word in re.findall(r"[A-Za-z_]\w*", text)}
    return [{"name": name, "columns": [
        {"name": column.name, "type": column.data_type, "used": column.name.lower() in used}
        for column in table.columns]} for name, table in tables.items()]
