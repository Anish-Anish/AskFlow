"""
Answers a narrower question from a pipeline that is already running.

"Sales in the South" needs nothing new while "sales by region" is running: it is one row of
those results. The same holds for a top 3 or a stricter limit. So no job is deployed and
no review is needed; the filter is applied when the rows are read.

That is only done when it gives exactly what a new pipeline would give, and when the
question itself names what is being narrowed. Anything else goes to the engineer.
Nothing here asks the AI.
"""
import re
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Tuple

from backend.pipeline import meaning, rolling
from backend.pipeline.spec import (
    AllColumnsFrom, AntiJoinStep, Condition, DeduplicationStep, FilterStep, MapStep,
    PipelineSpec, ResultTableSink, SessionWindowStep, StreamJoinStep, TopNStep,
    WindowAggregationStep, WriteMode,
)
from backend.services.stack_clients import PostgresTable

_ABOVE = ("GREATER_THAN", "GREATER_THAN_OR_EQUALS")
_BELOW = ("LESS_THAN", "LESS_THAN_OR_EQUALS")
_LEAVE_OUT = ("NOT_EQUALS", "NOT_IN")
_APPLICABLE = ("EQUALS", "IN", *_LEAVE_OUT, *_ABOVE, *_BELOW)
_NUMERIC = {"smallint", "integer", "bigint", "numeric", "decimal", "real", "double precision"}
_TEXT = {"text", "character varying", "character", "uuid"}

_EXCLUDING = r"(?:not|except|excluding|excludes?|without|other than|apart from)"
_MORE = re.compile(r" (above|over|more than|greater than|higher than|at least|exceeds?|"
                   r"exceeding|minimum|or more) ")
_LESS = re.compile(r" (below|under|less than|fewer than|lower than|at most|up to|maximum|"
                   r"or less|or fewer) ")
_HIGHEST = re.compile(r" (top|best|highest|most|largest|biggest) ")
_LOWEST = re.compile(r" (bottom|lowest|least|fewest|worst|smallest) ")


class _Filter(NamedTuple):
    step: str
    index: int
    condition: Condition
    origin: tuple           # the table column (or total) it really tests
    key: str                # equal for two conditions that test the same thing


# ── what the question says ───────────────────────────────────────────────────
def _words(question: str) -> str:
    """The question as plain words, without time periods (their numbers are not values)."""
    text = meaning.DURATION.sub(" ", question.lower().replace("_", " "))
    text = re.sub(r"\bover the (last|past|previous)\b", " ", text)
    text = re.sub(r"\b(no|not) (more|greater|higher) than\b", "at most", text)
    text = re.sub(r"\b(no|not) (less|fewer|lower) than\b", "at least", text)
    return f" {' '.join(re.findall(r'[0-9][0-9,]*(?:[.][0-9]+)?|[a-z]+', text))} "


def _named(words: str, value: Any, leaving_out: bool) -> bool:
    """Whether the question names this value, as something to keep or to leave out."""
    if isinstance(value, bool) or value is None:
        return False
    if isinstance(value, (int, float)):
        target = next((word for word in words.split() if word[0].isdigit()
                       and float(word.replace(",", "")) == float(value)), "")
    else:
        target = _words(str(value)).strip()
    if not target or f" {target} " not in words:
        return False
    after = re.search(rf" {_EXCLUDING}(?: [a-z]+){{0,2}} {re.escape(target)} ", words)
    return bool(after) == leaving_out


def _leaves_something_out(spec: PipelineSpec) -> bool:
    for step in spec.transforms:
        if isinstance(step, AntiJoinStep):
            return True
        if isinstance(step, FilterStep) and any(
                c.operator.value in _LEAVE_OUT
                or re.search(r"<>|!=|\bnot\b", c.expression or "", re.I) for c in step.conditions):
            return True
    return False


def left_out(question: str, spec: PipelineSpec, period: Optional[int] = None) -> bool:
    """
    True when the question asks for a number, a time period or an exclusion that the
    pipeline does not have. Such a pipeline must not be answered by an earlier one.
    """
    if re.search(rf" {_EXCLUDING} ", _words(question)) and not _leaves_something_out(spec):
        return True
    return any(not check["ok"] and check["kind"] != "no_period"
               for check in meaning.question_checks(question, spec, period))


# ── where each column comes from ─────────────────────────────────────────────
def _origins(spec: PipelineSpec, tables: Dict[str, PostgresTable]) -> Dict[str, Dict[str, tuple]]:
    """For every table and step: the column or total that each of its columns really is."""
    found = {name: {c.name: (name, c.name) for c in table.columns}
             for name, table in tables.items()}
    for step in spec.transforms:
        if isinstance(step, StreamJoinStep):
            out: Dict[str, tuple] = {}
            for field in step.output_fields or [AllColumnsFrom(all_from=step.left),
                                                AllColumnsFrom(all_from=step.right)]:
                if isinstance(field, AllColumnsFrom):
                    for name, origin in found.get(field.all_from, {}).items():
                        out.setdefault(name, origin)
                    continue
                relation, _, name = str(field).rpartition(".")
                relation = relation or (step.left if name in found.get(step.left, {})
                                        else step.right)
                out.setdefault(name, found.get(relation, {}).get(name, (relation, name)))
        elif isinstance(step, AntiJoinStep):
            out = dict(found.get(step.left, {}))
        else:
            source = found.get(step.source, {})
            if isinstance(step, MapStep):
                out = {**source, **{c.alias: ("computed", meaning.sql_text(c.expression))
                                    for c in step.computed_fields}}
            elif isinstance(step, (WindowAggregationStep, SessionWindowStep)):
                keys = step.group_by if isinstance(step, WindowAggregationStep) else step.session_key
                out = {key: source.get(key, ("?", key)) for key in keys}
                for item in getattr(step, "aggregations", []):
                    out[item.alias] = ("total", item.function.value,
                                       source.get(item.field, ("?", item.field)),
                                       meaning.sql_text(item.condition or ""))
            else:
                out = dict(source)
        found[step.id] = out
    return found


# ── comparing the filters ────────────────────────────────────────────────────
def _values(condition: Condition) -> list:
    value = condition.values if condition.values is not None else condition.value
    return list(value) if isinstance(value, list) else [value]


def _filters(spec: PipelineSpec, origins: Dict[str, Dict[str, tuple]]) -> List[_Filter]:
    found = []
    for step in spec.transforms:
        if not isinstance(step, FilterStep):
            continue
        for index, condition in enumerate(step.conditions):
            name = condition.field.split(".")[-1]
            origin = origins.get(step.source, {}).get(name, ("?", name))
            key = repr((origin, condition.operator.value, sorted(map(repr, _values(condition))),
                        condition.field_ref, meaning.sql_text(condition.expression or "")))
            found.append(_Filter(step.id, index, condition, origin, key))
    return found


def _implies(narrow: Condition, wide: Condition) -> bool:
    """Whether every value that passes `narrow` also passes `wide`."""
    new, old = narrow.operator.value, wide.operator.value
    if old == "IN" and new in ("EQUALS", "IN"):
        return set(map(repr, _values(narrow))) <= set(map(repr, _values(wide)))
    for direction, sign in ((_ABOVE, 1), (_BELOW, -1)):
        if new in direction and old in direction:
            a, b = narrow.value, wide.value
            if not all(isinstance(v, (int, float)) for v in (a, b)):
                return False
            # "at least 5" does not imply "more than 5"
            strict = not (old == direction[0] and new == direction[1])
            return (a - b) * sign > 0 or (a == b and strict)
    return False


def _commutes(spec: PipelineSpec, origins: dict, found: _Filter) -> bool:
    """Whether filtering at this step gives the same rows as filtering the final result."""
    step = spec.find_step(found.step)
    if not all(c.logical_operator.upper() == "AND" for c in step.conditions[1:]):
        return False
    current, sink = found.step, spec.sink[0].source
    while current != sink:
        users = [s for s in spec.transforms if current in
                 (getattr(s, "source", None), getattr(s, "left", None), getattr(s, "right", None))]
        if len(users) != 1:
            return False
        step = users[0]
        if isinstance(step, StreamJoinStep):
            kind = step.join_type.upper()
            if not (kind == "INNER" or (kind == "LEFT" and current == step.left)
                    or (kind == "RIGHT" and current == step.right)):
                return False
        elif isinstance(step, AntiJoinStep):
            if current != step.left:
                return False
        elif isinstance(step, (WindowAggregationStep, DeduplicationStep)):
            keys = step.group_by if isinstance(step, WindowAggregationStep) else step.key
            if found.origin not in [origins.get(step.source, {}).get(key) for key in keys]:
                return False
        elif not isinstance(step, (FilterStep, MapStep, TopNStep)):
            return False
        current = step.id
    return True


def _without(spec: PipelineSpec, filters: List[_Filter], steps: List[str]) -> PipelineSpec:
    """The pipeline without those conditions and steps."""
    copy = spec.model_copy(deep=True)
    dropped = {(f.step, f.index) for f in filters}
    replaced: Dict[str, str] = {}
    kept = []
    for step in copy.transforms:
        for side in ("source", "left", "right"):
            if getattr(step, side, None) in replaced:
                setattr(step, side, replaced[getattr(step, side)])
        if isinstance(step, FilterStep):
            step.conditions = [c for i, c in enumerate(step.conditions)
                               if (step.id, i) not in dropped]
        if step.id in steps or (isinstance(step, FilterStep) and not step.conditions):
            replaced[step.id] = step.source
            continue
        kept.append(step)
    copy.transforms = kept
    for sink in copy.sink:
        sink.source = replaced.get(sink.source, sink.source)
    return copy


def _signature(spec: PipelineSpec, tables: Dict[str, PostgresTable]) -> tuple:
    copy = spec.model_copy(deep=True)
    sink = copy.sink[0]
    if isinstance(copy.find_step(sink.source), WindowAggregationStep):
        # rows per time period: the sink's write mode and key are not used
        sink.write_mode, sink.upsert_key = WriteMode.APPEND, None
    return (meaning.fingerprint(copy),
            sorted(map(repr, _origins(copy, tables).get(sink.source, {}).values())))


def _result_columns(running: PipelineSpec, origins: dict,
                    period: Optional[int]) -> Dict[tuple, Tuple[str, bool]]:
    """What the running answer can be filtered on: origin -> (column, is an added-up total)."""
    source = origins.get(running.sink[0].source, {})
    if not period:
        return {origin: (name, False) for name, origin in source.items()}
    groups, totals = rolling.answer_columns(running)
    found = {source[name]: (name, False) for name in groups}
    for name, how in totals:
        if how == "avg":
            _, _, field, condition = source[f"{name}__sum"]
            found[("total", "AVG", field, condition)] = (name, True)
        else:
            found[source[name]] = (name, True)
    return found


# ── the decision ─────────────────────────────────────────────────────────────
def narrowing(question: str, asked: PipelineSpec, running: PipelineSpec,
              tables: Dict[str, PostgresTable], spelled: Callable[[str, str], Optional[str]]
              ) -> Optional[Tuple[Optional[int], dict]]:
    """
    (minutes, what to apply) to answer `asked` from the rows of `running`, or None when
    that would not be exact.

    `spelled(column, value)` says how the results write a text value ("South" -> "SOUTH"),
    or None if it is not in them; then the engineer looks at it instead.
    """
    for spec in (asked, running):       # reports only: a new alert always needs a review
        if len(spec.sink) != 1 or not isinstance(spec.sink[0], ResultTableSink):
            return None
        if any(isinstance(step, SessionWindowStep) for step in spec.transforms):
            return None
    asked = asked.model_copy(deep=True)
    origins, other_origins = _origins(asked, tables), _origins(running, tables)

    # which conditions are only in the question's pipeline, and only in the running one
    unmatched = _filters(running, other_origins)
    extra = []
    for found in _filters(asked, origins):
        same = next((u for u in unmatched if u.key == found.key), None)
        if same:
            unmatched.remove(same)
        else:
            extra.append(found)
    for wide in unmatched:      # a running condition may go only if a stricter one replaces it
        if not any(n.origin == wide.origin and _implies(n.condition, wide.condition)
                   for n in extra):
            return None

    # "top N" must be the last step, and no longer than the running one's
    tops = [s for s in asked.transforms if isinstance(s, TopNStep)]
    other_tops = [s for s in running.transforms if isinstance(s, TopNStep)]
    if len(tops) > 1 or len(other_tops) > 1 or (other_tops and (not tops or extra)):
        return None
    top = None
    if tops:
        step = tops[0]
        if asked.sink[0].source != step.id:
            return None
        by, order = origins.get(step.source, {}).get(step.order_by), step.order.upper()
        if other_tops:
            wider = other_tops[0]
            same_order = (other_origins.get(wider.source, {}).get(wider.order_by),
                          wider.order.upper()) == (by, order)
            if not same_order or step.n > wider.n:
                return None
        if not other_tops or step.n < other_tops[0].n:
            top = (by, order, step.n)
    if not extra and not top:
        return None

    # "South sales" may come as one total; the running pipeline keeps it as the South row
    windows = [s for s in asked.transforms if isinstance(s, WindowAggregationStep)]
    other_window = next((s for s in running.transforms
                         if isinstance(s, WindowAggregationStep)), None)
    if len(windows) == 1 and other_window:
        window = windows[0]
        available = origins.get(window.source, {})
        grouped = [available.get(name) for name in window.group_by]
        other_grouped = [other_origins.get(other_window.source, {}).get(name)
                         for name in other_window.group_by]
        for found in extra:
            if (found.condition.operator.value == "EQUALS" and found.origin not in grouped
                    and found.origin in other_grouped):
                name = next((n for n, origin in available.items() if origin == found.origin), None)
                if name:
                    window.group_by.append(name)
                    grouped.append(found.origin)
        origins = _origins(asked, tables)

    if not all(_commutes(asked, origins, found) for found in extra):
        return None
    if not all(_commutes(running, other_origins, found) for found in unmatched):
        return None

    # with those taken away, both must be the same pipeline
    base = _without(asked, extra, [s.id for s in tops])
    period = rolling.rolling_period(question)
    if period and rolling.can_roll(base):
        base = rolling.make_rolling(base)
    else:
        period = None
    other_base = _without(running, unmatched, [s.id for s in other_tops])
    if _signature(base, tables) != _signature(other_base, tables):
        return None
    # "top N" over several time periods would mix them up
    if top and not period and any(isinstance(s, WindowAggregationStep) for s in running.transforms):
        return None

    # the question has to name what is applied
    words = _words(question)
    if re.search(rf" {_EXCLUDING} ", words) and not _leaves_something_out(asked):
        return None
    if not all(check["ok"] for check in meaning.question_checks(question, asked, period)):
        return None
    columns = _result_columns(running, other_origins, period)
    view: Dict[str, Any] = {"filters": [], "totals": [], "top": None, "words": []}
    for found in extra:
        condition, operator = found.condition, found.condition.operator.value
        if (operator not in _APPLICABLE or condition.expression or condition.field_ref
                or found.origin not in columns):
            return None
        kind = "number" if found.origin[0] == "total" else next(
            (c.data_type for c in getattr(tables.get(found.origin[0]), "columns", [])
             if c.name == found.origin[1]), "")
        numeric = kind == "number" or kind in _NUMERIC
        values = _values(condition)
        if operator in _ABOVE + _BELOW and not (
                numeric and (_MORE if operator in _ABOVE else _LESS).search(words)):
            return None
        for value in values:
            fits = (isinstance(value, (int, float)) if numeric
                    else kind in _TEXT and isinstance(value, str))
            if not fits or not _named(words, value, operator in _LEAVE_OUT):
                return None
        column, added_up = columns[found.origin]
        if not numeric:
            values = [spelled(column, value) for value in values]
            if None in values:
                return None
        several = operator in ("IN", "NOT_IN")
        view["totals" if added_up else "filters"].append(
            [column, operator, values if several else values[0]])
        view["words"].append(meaning.condition_words(condition.model_copy(update=(
            {"values": values} if several else {"value": values[0], "values": None}))))
    if top:
        by, order, count = top
        direction = _HIGHEST if order == "DESC" else _LOWEST
        if by not in columns or not direction.search(words) or not _named(words, count, False):
            return None
        column = columns[by][0]
        view["top"] = [column, order, count]
        view["words"].append(f"{'top' if order == 'DESC' else 'bottom'} {count} "
                             f"by {column.replace('_', ' ')}")
    return period, view
