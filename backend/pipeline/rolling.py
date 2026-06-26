"""
One running pipeline for "the last N minutes", whatever N is.

"Sales in the last 10 minutes" and "sales in the last 30 minutes" need the same data. So
the pipeline keeps totals for every one minute, and the answer adds up as many minutes as
were asked for. The engineer approves it once; later questions reuse it.
"""
import re
from typing import List, Optional, Set, Tuple

from backend.pipeline.spec import (
    Aggregation, AggregationFunction, PipelineSpec, ResultTableSink, TimeUnit, TopNStep,
    WindowAggregationStep, WindowType, WriteMode, render_pipeline_yaml,
)

_ROLLING = re.compile(r"\b(last|past|previous|rolling|recent)\b", re.I)
_PERIOD = re.compile(r"(\d+)[\s-]*(minute|min|hour|hr|day)s?\b", re.I)
_SINGLE = re.compile(r"\b(?:last|past|previous)\s+(minute|hour|day)\b", re.I)
_UNIT = {"minute": 1, "min": 1, "hour": 60, "hr": 60, "day": 1440}
# totals that can be added up from one-minute pieces
_COMBINABLE = {"COUNT", "COUNT_IF", "SUM", "MIN", "MAX", "AVG"}
# periods as people say them, rewritten with digits so one pattern reads them all
_SPOKEN = ((r"\bhalf(?:\s+an?)?[\s-]+hour\b", "30 minutes"),
           (r"\bquarter(?:\s+of\s+an)?[\s-]+hour\b", "15 minutes"))
_ONES = "one two three four five six seven eight nine".split()
_NUMBERS = {word: number for number, word in enumerate(
    _ONES + "ten eleven twelve thirteen fourteen fifteen".split(), 1)}
_NUMBERS.update(twenty=20, thirty=30, forty=40, fifty=50, sixty=60, ninety=90)
_WORDED = re.compile(rf"\b({'|'.join(_NUMBERS)})(?:[\s-]({'|'.join(_ONES)}))?"
                     r"(?=[\s-]+(?:minute|min|hour|hr|day|week|month)s?\b)", re.I)


def in_digits(question: str) -> str:
    """ "the last half hour" and "thirty minutes" as "30 minutes". """
    for pattern, words in _SPOKEN:
        question = re.sub(pattern, words, question, flags=re.I)
    return _WORDED.sub(lambda found: str(_NUMBERS[found[1].lower()]
                                         + _NUMBERS.get((found[2] or "").lower(), 0)), question)


def rolling_period(question: str) -> Optional[int]:
    """Minutes, if the question asks about "the last N minutes/hours/days"."""
    question = in_digits(question)
    single = _SINGLE.search(question)
    if single:
        return _UNIT[single.group(1).lower()]
    if not _ROLLING.search(question):
        return None
    match = _PERIOD.search(question)
    return int(match.group(1)) * _UNIT[match.group(2).lower()] if match else None


def period_words(minutes: int) -> str:
    for size, word in ((1440, "day"), (60, "hour"), (1, "minute")):
        if minutes % size == 0:
            count = minutes // size
            return f"{count} {word}{'' if count == 1 else 's'}"
    return f"{minutes} minutes"


def _answer_step(spec: PipelineSpec) -> Optional[WindowAggregationStep]:
    """The time-window step that every result table is filled from, if there is one."""
    sources = {sink.source for sink in spec.sink if isinstance(sink, ResultTableSink)}
    if len(sources) != 1:
        return None
    step = spec.find_step(sources.pop())
    return step if isinstance(step, WindowAggregationStep) else None


def can_roll(spec: PipelineSpec) -> bool:
    step = _answer_step(spec)
    return bool(step and all(isinstance(sink, ResultTableSink) for sink in spec.sink)
                and step.window.type != WindowType.SESSION
                and all(a.function.value in _COMBINABLE for a in step.aggregations))


def make_rolling(spec: PipelineSpec) -> PipelineSpec:
    """The same pipeline keeping one-minute totals (call only if can_roll)."""
    rolled = spec.model_copy(deep=True)
    step = _answer_step(rolled)
    step.window.type = WindowType.TUMBLING
    step.window.size, step.window.unit = 1, TimeUnit.MINUTES
    step.window.slide = step.window.slide_unit = step.window.gap = None

    totals: List[Aggregation] = []
    for item in step.aggregations:
        if item.function == AggregationFunction.AVG:      # averages need sum and count
            totals.append(Aggregation(alias=f"{item.alias}__sum", field=item.field,
                                      function=AggregationFunction.SUM))
            totals.append(Aggregation(alias=f"{item.alias}__count", field=item.field,
                                      function=AggregationFunction.COUNT))
        else:
            totals.append(item)
    step.aggregations = totals
    for sink in rolled.sink:                    # each minute is a new row, never replaced
        sink.write_mode, sink.upsert_key = WriteMode.APPEND, None
    return rolled


def _without_top(spec: PipelineSpec):
    """(the pipeline without a final "top N" over a time window, that step), else (spec, None)."""
    sources = {sink.source for sink in spec.sink}
    step = spec.find_step(sources.pop()) if len(sources) == 1 else None
    if not (isinstance(step, TopNStep)
            and isinstance(spec.find_step(step.source), WindowAggregationStep)
            and all(isinstance(sink, ResultTableSink) for sink in spec.sink)
            and not any(step.id in (getattr(other, "source", None), getattr(other, "left", None),
                                    getattr(other, "right", None)) for other in spec.transforms)):
        return spec, None
    lifted = spec.model_copy(deep=True)
    lifted.transforms = [other for other in lifted.transforms if other.id != step.id]
    for sink in lifted.sink:
        sink.source = step.source
    return lifted, step


def _top_view(column: str, order: str, count: int) -> dict:
    """A "top N" to apply when the rows are read, in the form narrowed answers use."""
    order = "ASC" if order.upper() == "ASC" else "DESC"
    words = f"{'top' if order == 'DESC' else 'bottom'} {count} by {column.replace('_', ' ')}"
    return {"filters": [], "totals": [], "top": [column, order, count], "words": [words]}


def top_in_words_of(running: PipelineSpec, asked: PipelineSpec, view: dict) -> Optional[dict]:
    """
    The "top N" of `asked`, to apply to the rows of `running`, a pipeline that does the same.

    One may call a total "sales" and the other "revenue", so the total is looked up by what
    it adds up. None if it is not there.
    """
    column, order, count = view["top"]
    mine, theirs = _answer_step(asked), _answer_step(running)
    if not (mine and theirs):
        return None
    if column not in mine.group_by:
        wanted = next((total for name, *total in _shown_totals(mine) if name == column), None)
        column = next((name for name, *total in _shown_totals(theirs) if total == wanted), None)
    return _top_view(column, order, count) if column else None


def as_asked(question: str, result, pipeline_yaml: str, validator):
    """
    A "last N minutes" question is answered from one-minute totals.

    Takes a validation result and returns (result, yaml, minutes, view): the rolled pipeline
    when the question and the pipeline allow it, otherwise what came in with None, None.

    A "top N" cannot stay in a rolled pipeline, because ranking one-minute rows means
    nothing. It comes back as `view`, applied to the added-up totals when they are read.
    """
    minutes = rolling_period(question)
    if minutes and result.valid:
        spec, top = _without_top(result.spec)
        if can_roll(spec):
            rolled_yaml = render_pipeline_yaml(make_rolling(spec))
            rolled = validator.validate_yaml(rolled_yaml)
            if rolled.valid:
                view = _top_view(top.order_by, top.order, top.n) if top else None
                return rolled, rolled_yaml, minutes, view
    return result, pipeline_yaml, None, None


def _shown_totals(step: WindowAggregationStep) -> List[tuple]:
    """(column shown, how to add it up, function, field, condition) for one-minute rows."""
    names = {item.alias for item in step.aggregations}
    totals = []
    for item in step.aggregations:
        alias, function = item.alias, item.function.value
        what = (function, item.field, item.condition)
        if alias.endswith("__sum") and f"{alias[:-5]}__count" in names:
            totals.append((alias[:-5], "avg", *what))
        elif alias.endswith("__count") and f"{alias[:-7]}__sum" in names:
            continue
        else:
            how = function.lower() if function in ("MIN", "MAX") else "sum"
            totals.append((alias, how, *what))
    return totals


def answer_columns(spec: PipelineSpec) -> Optional[Tuple[List[str], List[Tuple[str, str]]]]:
    """(group columns, [(column, how to add up)]) to answer from one-minute rows."""
    step = _answer_step(spec)
    if not step:
        return None
    return list(step.group_by), [(name, how) for name, how, *_ in _shown_totals(step)]


def measure_columns(spec: PipelineSpec) -> Set[str]:
    """Result columns that are safe to add up: sums and counts, never ids or averages."""
    step = _answer_step(spec)
    if not step:
        return set()
    return {item.alias.lower() for item in step.aggregations
            if item.function.value in ("SUM", "COUNT", "COUNT_IF")
            and not item.alias.endswith(("__sum", "__count"))}
