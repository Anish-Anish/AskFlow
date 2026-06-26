"""
Turns a PipelineSpec into the Postgres queries that run it.

Each sink gets one SELECT over the live store tables. Every step of the pipeline is one
named part of its WITH clause, in the order the YAML lists them:

    WITH "orders"   AS (SELECT ... FROM public."orders"),       the source tables
         "filtered" AS (SELECT ... FROM "orders" WHERE ...),    one per transform
         "totals"   AS (SELECT window_start, ... GROUP BY ...)
    SELECT ... FROM "totals"                                    what the sink receives

The scheduler (services/scheduler.py) runs these queries every few seconds. The query only
reads; writing the rows into the results table is done separately, so nothing the model
wrote can ever change data.

A query answers "what is true in the store now". The extra conditions in it are about time:

  * an alert on a LOW total only looks at periods that have ended
  * "no matching row within N minutes" is only decided once the N minutes are over
  * an alert only looks at periods that ended after the pipeline was deployed
"""
import re
from typing import Any, Dict, List, NamedTuple, Optional

from pydantic import BaseModel, Field

from backend.core.config import Settings
from backend.pipeline.spec import (
    AllColumnsFrom, AntiJoinStep, Condition, DeduplicationStep, DELIVERY_SINK_TYPES,
    FilterStep, MapStep, PipelineSpec, PostgresWriteSink, ResultTableSink, SessionWindowStep,
    StreamJoinStep, TimeUnit, TopNStep, Window, WindowAggregationStep, WindowType,
)
from backend.services.stack_clients import PostgresTable, is_identifier

WINDOW_COLUMNS = ["window_start", "window_end"]
_SECONDS = {TimeUnit.SECONDS: 1, TimeUnit.MINUTES: 60, TimeUnit.HOURS: 3600,
            TimeUnit.DAYS: 86400}
_DIFF_SECONDS = {"SECOND": 1, "MINUTE": 60, "HOUR": 3600, "DAY": 86400}
_EPOCH = "TIMESTAMP '1970-01-01'"
_SYMBOLS = {
    "EQUALS": "=", "NOT_EQUALS": "<>", "GREATER_THAN": ">", "GREATER_THAN_OR_EQUALS": ">=",
    "LESS_THAN": "<", "LESS_THAN_OR_EQUALS": "<=", "LIKE": "LIKE", "IN": "IN", "NOT_IN": "NOT IN",
}
_DATEDIFF = re.compile(r"\bDATEDIFF\s*\(\s*([^,()]+?)\s*,\s*([^,()]+?)\s*\)", re.IGNORECASE)
_DIFF = re.compile(r"\bTIMESTAMPDIFF\s*\(\s*(SECOND|MINUTE|HOUR|DAY)\s*,\s*([^,()]+?)\s*,"
                   r"\s*([^,()]+?)\s*\)", re.IGNORECASE)
_DATEDIFF_UNIT = re.compile(r"\bDATEDIFF\s*\(\s*(SECOND|MINUTE|HOUR|DAY)\s*,", re.IGNORECASE)
_INTERVAL_OF = re.compile(r"\bINTERVAL\s*\((.+)\)\s*(SECOND|MINUTE|HOUR|DAY)S?\b", re.IGNORECASE)
_STRINGS = re.compile(r"'(?:[^']|'')*'")
_PREDICATE = re.compile(r"[<>=]|\b(AND|OR|NOT|IS|IN|LIKE|BETWEEN|EXISTS|TRUE|FALSE)\b", re.I)
# The model's text runs inside Postgres, so it may only be an expression about the row:
# no second statement, no query of another table, no server function.
_FORBIDDEN = re.compile(
    r";|--|/\*|\$|\b(select|insert|update|delete|drop|alter|create|grant|revoke|truncate|copy)\b"
    r"|\b(pg_\w*|lo_\w+|dblink\w*|set_config|current_setting|query_to_xml\w*)\b", re.IGNORECASE)


# ── the model's SQL, said the Postgres way ───────────────────────────────────
def checked(expression: str) -> str:
    """The expression, or ValueError if it does more than describe a row."""
    found = _FORBIDDEN.search(_STRINGS.sub("''", expression))
    if found:
        raise ValueError(f"'{found.group(0)}' is not allowed in an expression: {expression[:80]}")
    return expression


def postgres_expression(sql: str) -> str:
    """The model learned another SQL dialect; say the same thing in Postgres."""
    sql = checked(sql).replace("`", "")
    sql = _DATEDIFF_UNIT.sub(r"TIMESTAMPDIFF(\1,", sql)
    sql = _INTERVAL_OF.sub(r"((\1) * INTERVAL '1 \2')", sql)
    sql = _DATEDIFF.sub(r"TIMESTAMPDIFF(DAY, \2, \1)", sql)
    sql = _DIFF.sub(lambda m: (f"TRUNC(EXTRACT(EPOCH FROM (CAST({m[3]} AS TIMESTAMP) - "
                               f"CAST({m[2]} AS TIMESTAMP))) / {_DIFF_SECONDS[m[1].upper()]})"), sql)
    sql = re.sub(r"\bCURRENT_TIMESTAMP\b|\bNOW\s*\(\s*\)", "LOCALTIMESTAMP", sql, flags=re.I)
    return re.sub(r"\bINTERVAL\s+(\d+)\s+([A-Za-z]+)", r"INTERVAL '\1 \2'", sql, flags=re.I)


def is_predicate(expression: str) -> bool:
    """
    Whether a condition's `expression` is a whole test ("a > b"). The model usually writes
    only the right-hand side ("CURRENT_DATE"), which needs the field and operator.
    """
    text = _STRINGS.sub("''", expression).strip()
    return not text.upper().startswith("CASE") and bool(_PREDICATE.search(text))


def sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def sql_condition(condition: Condition) -> str:
    """One filter predicate as Postgres SQL."""
    operator = condition.operator.value
    if condition.expression and is_predicate(condition.expression):
        return f"({postgres_expression(condition.expression)})"
    field = postgres_expression(condition.field)
    if operator == "IS_NULL":
        return f"{field} IS NULL"
    if operator == "IS_NOT_NULL":
        return f"{field} IS NOT NULL"
    if condition.expression:
        right = f"({postgres_expression(condition.expression)})"
    elif operator in ("IN", "NOT_IN"):
        values = condition.values if condition.values is not None else condition.value
        values = values if isinstance(values, (list, tuple)) else [values]
        right = f"({', '.join(sql_literal(v) for v in values)})"
    elif condition.field_ref:
        right = postgres_expression(condition.field_ref)
    else:
        right = sql_literal(condition.value)
    return f"{field} {_SYMBOLS[operator]} {right}"


def sql_where(conditions: List[Condition]) -> str:
    """Combine conditions using each one's own logical_operator (the first one's is ignored)."""
    parts = [sql_condition(conditions[0])]
    for condition in conditions[1:]:
        joiner = "OR" if (condition.logical_operator or "").upper() == "OR" else "AND"
        parts.append(f"{joiner} {sql_condition(condition)}")
    return " ".join(parts)


def _name(value: str) -> str:
    """A table or column name, quoted the way an unquoted name would be read."""
    if not is_identifier(value):
        raise ValueError(f"'{value}' is not a plain name")
    return f'"{value.lower()}"'


def _names(values: List[str]) -> str:
    return ", ".join(map(_name, values))


def _interval(seconds: int) -> str:
    return f"INTERVAL '{int(seconds)} seconds'"


def _lateness_seconds(value) -> int:
    """allowed_lateness as the model writes it: 30, "30s", "5m" or "1h"."""
    found = re.match(r"\s*(\d+)\s*([smhd]?)", str(value or "0"), re.IGNORECASE)
    if not found:
        return 0
    return int(found[1]) * {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}[found[2].lower()]


def is_time(data_type: str) -> bool:
    return (data_type or "").strip().lower().startswith("timestamp")


# ── what comes out ───────────────────────────────────────────────────────────
class SinkQuery(BaseModel):
    """The query for one sink. It returns `columns`, then `key_count` identifying values."""

    sink_id: str
    kind: str                             # the sink's type: results_table, slack, ...
    sql: str
    columns: List[str]
    key_count: int = 0                    # columns __key0, __key1, ... after `columns`
    one_row_per_key: bool = False         # an UPSERT: a later row replaces an earlier one
    order_column: Optional[str] = None    # says which of two such rows is the later one
    table: Optional[str] = None           # "schema.table" for a results table


class ResultTable(BaseModel):
    """A table a pipeline writes its results into."""

    table: str
    columns: Dict[str, str]               # column name -> Postgres type


class BuiltPipeline(BaseModel):
    """The compiled form of one pipeline."""

    pipeline_name: str
    queries: List[SinkQuery] = Field(default_factory=list)
    tables: Dict[str, PostgresTable] = Field(default_factory=dict)   # the source tables
    sink_targets: List[str] = Field(default_factory=list)            # database tables written to
    result_tables: List[ResultTable] = Field(default_factory=list)   # filled by the validator
    result_table: Optional[str] = None    # "schema.table" a business answer is read from

    def script(self) -> str:
        """The queries as one readable text (shown on the review card)."""
        blocks = []
        for query in self.queries:
            if query.table:
                what = f"rows of {query.table} are replaced with this result"
            elif query.kind == "slack":
                what = "Slack gets a message when a row starts matching"
            elif query.kind == "postgres_write":
                what = "each newly matching row is written to the store once"
            else:
                what = f"a '{query.kind}' sink: evaluated, but nothing is delivered"
            blocks.append(f"-- {query.sink_id}: {what}\n{query.sql};")
        return "\n\n".join(blocks)


class _Relation(NamedTuple):
    """What is known about one table or step: its columns and what identifies a row."""

    columns: List[str]
    times: List[str]              # the columns that hold a date and time
    keys: List[str]
    sliding: bool = False         # made from overlapping time periods


# ── the compiler ─────────────────────────────────────────────────────────────
class PostgresCompiler:
    """Builds the Postgres queries for one pipeline."""

    def __init__(self, settings: Settings):
        self._settings = settings

    def build(self, spec: PipelineSpec, tables: Dict[str, PostgresTable],
              source_schema: Optional[str] = None,
              alerts_since: Optional[str] = None) -> BuiltPipeline:
        """
        `alerts_since` ("YYYY-MM-DD HH:MM:SS", the database's clock) is given by the
        scheduler, so that an alert is not sent for periods that ended before deployment.
        """
        built = BuiltPipeline(pipeline_name=spec.name, tables=tables)
        for sink in spec.sink:
            query = self.sink_query(spec, tables, sink, source_schema, alerts_since)
            built.queries.append(query)
            if query.table:
                if query.table in built.sink_targets:
                    raise ValueError(f"two sinks write to {query.table}; give each its own table")
                built.sink_targets.append(query.table)
                built.result_table = built.result_table or query.table
            elif isinstance(sink, PostgresWriteSink):
                built.sink_targets.append(f"{self._settings.postgres_db}."
                                          f"{self._settings.postgres_schema}.{sink.table}")
        return built

    def sink_query(self, spec, tables, sink, source_schema=None, alerts_since=None) -> SinkQuery:
        since = None if isinstance(sink, ResultTableSink) else alerts_since
        parts, relations = self.with_parts(spec, tables, sink.source, source_schema, since)
        relation = relations[sink.source]
        columns, selected = list(relation.columns), [_name(c) for c in relation.columns]
        keys, one_per_key, table = list(relation.keys), False, None

        if isinstance(sink, ResultTableSink):
            table_name = sink.table_name
            if not is_identifier(table_name):
                raise ValueError(f"sink '{sink.id}': '{table_name}' is not a valid Postgres "
                                 f"name (use letters, digits and _)")
            table = f"{self._settings.results_schema}.{table_name}"
            upsert = sink.write_mode.value in ("UPSERT", "UPDATE")
            # totals per time period keep the period in their key, or a newer period would
            # overwrite an older one
            if upsert and sink.upsert_key and "window_start" not in relation.columns:
                missing = [k for k in sink.upsert_key if k.lower() not in relation.columns]
                if missing:
                    raise ValueError(f"sink '{sink.id}': upsert_key '{missing[0]}' is not a "
                                     f"column of '{sink.source}'")
                keys, one_per_key = [k.lower() for k in sink.upsert_key], True
        elif relation.sliding:
            # one burst of activity is in many overlapping periods; alert once, not per period
            keys = [k for k in keys if k not in WINDOW_COLUMNS]
            keys = keys or ([] if "window_start" not in relation.columns else ["'all'"])

        if isinstance(sink, PostgresWriteSink) and sink.fields_mapping:
            columns, selected = [], []
            for target, source in sink.fields_mapping.items():
                columns.append(target.lower())
                selected.append(f"{postgres_expression(source)} AS {_name(target)}")

        usable = keys and all(k == "'all'" or k in relation.columns for k in keys)
        keys = keys if usable else []        # none: the whole row identifies it
        selected += [f"{k if k.startswith(chr(39)) else _name(k)} AS __key{i}"
                     for i, k in enumerate(keys)]
        sql = (f"WITH {', '.join(parts)}\n"
               f"SELECT {', '.join(selected)}\nFROM {_name(sink.source)}")
        if table and relation.times:
            # a results table holds the newest rows: a year of one-minute totals must not
            # make the pipeline fail
            newest = [f"{_name(relation.times[0])} DESC NULLS LAST"]
            newest += [_name(k) for k in keys if k in relation.columns]
            sql += (f"\nORDER BY {', '.join(newest)} "
                    f"LIMIT {int(self._settings.max_result_rows)}")
        return SinkQuery(sink_id=sink.id, kind=sink.type, sql=sql, columns=columns,
                         key_count=len(keys), one_row_per_key=one_per_key,
                         order_column=relation.times[0] if relation.times else None, table=table)

    def with_parts(self, spec: PipelineSpec, tables: Dict[str, PostgresTable], target: str,
                   source_schema: Optional[str] = None, since: Optional[str] = None):
        """(the WITH entries needed to make `target`, what is known about each relation)."""
        schema = source_schema or self._settings.postgres_schema
        if not is_identifier(schema):
            raise ValueError(f"'{schema}' is not a plain name")
        needed = _upstream(spec, target)
        relations: Dict[str, _Relation] = {}
        parts: List[str] = []
        primary_keys = {t.table: t.primary_key for t in spec.source.tables}
        for table_name, primary_key in primary_keys.items():
            table = tables.get(table_name)
            if table is None:
                raise ValueError(f"table '{table_name}' does not exist in the database")
            columns = table.column_names()
            relations[table_name] = _Relation(
                columns, [c.name for c in table.columns if is_time(c.data_type)],
                [primary_key] if primary_key in columns else [])
            if table_name in needed:
                parts.append(f"{_name(table_name)} AS NOT MATERIALIZED (\n  SELECT "
                             f"{_names(columns)} FROM {schema}.{_name(table_name)})")

        waiting = _steps_that_wait(spec)
        # only the last time period step before the target is cut off at "recent"
        recent = _nearest_windows(spec, target) if since else set()
        for step in spec.transforms:
            if step.id not in needed:
                continue
            missing = [name for name in spec.upstream_of(step) if name not in relations]
            if missing:
                raise ValueError(f"step '{step.id}' reads from unknown '{missing[0]}'")
            if isinstance(step, StreamJoinStep):
                sql, relations[step.id] = self._join(spec, step, relations)
            else:
                sql, relations[step.id] = self._step(step, relations, step.id in waiting,
                                                     since if step.id in recent else None)
            parts.append(f"{_name(step.id)} AS (\n  {sql})")
        if target not in relations:
            raise ValueError(f"nothing produces '{target}'")
        return parts, relations

    # ── one step ─────────────────────────────────────────────────────────────
    def _step(self, step, relations, waits: bool, since: Optional[str]):
        if isinstance(step, AntiJoinStep):
            return self._anti_join(step, relations)

        source = relations[step.source]
        origin, columns = _name(step.source), _names(source.columns)

        if isinstance(step, FilterStep):
            return f"SELECT {columns} FROM {origin}\n  WHERE {sql_where(step.conditions)}", source

        if isinstance(step, MapStep):
            added = {c.alias.lower(): postgres_expression(c.expression)
                     for c in step.computed_fields}
            kept = [c for c in source.columns if c not in added]
            selected = [_name(c) for c in kept]
            selected += [f"{sql} AS {_name(alias)}" for alias, sql in added.items()]
            times = [c for c in source.times if c in kept]
            times += [alias for alias, sql in added.items()
                      if sql in source.times or sql == "LOCALTIMESTAMP"]
            keys = [k for k in source.keys if k not in added]
            return (f"SELECT {', '.join(selected)} FROM {origin}",
                    source._replace(columns=kept + list(added), times=times,
                                    keys=keys if len(keys) == len(source.keys) else []))

        if isinstance(step, WindowAggregationStep):
            return self._window(step, source, waits, since)

        if isinstance(step, SessionWindowStep):
            clock = f"CAST({_name(_time_column(step.id, source, step.watermark_field))} AS TIMESTAMP)"
            gap = step.gap * _SECONDS[step.gap_unit]
            keys = [k.lower() for k in step.session_key]
            return self._grouped_by_session(
                origin, clock, gap, keys, [], waits, since,
                self._late(None)), _Relation(WINDOW_COLUMNS + keys, list(WINDOW_COLUMNS),
                                             ["window_start"] + keys, source.sliding)

        if isinstance(step, DeduplicationStep):
            return self._deduplication(step, source)

        if isinstance(step, TopNStep):
            order = "ASC" if step.order.upper() == "ASC" else "DESC"
            ranking = f"{_name(step.order_by)} {order} NULLS LAST"
            if not set(WINDOW_COLUMNS) <= set(source.columns):
                return (f"SELECT {columns} FROM {origin}\n  ORDER BY {ranking} LIMIT {int(step.n)}",
                        source)
            # over time periods, "top N" means the top N of each period, not of all time
            return (f"SELECT {columns} FROM (\n    SELECT *, ROW_NUMBER() OVER (PARTITION BY "
                    f"window_start, window_end ORDER BY {ranking}) AS __rank FROM {origin}\n"
                    f"  ) AS ranked WHERE __rank <= {int(step.n)}", source)

        raise ValueError(f"step '{step.id}' has an unsupported type")

    def _join(self, spec: PipelineSpec, step: StreamJoinStep, relations):
        left, right = relations[step.left], relations[step.right]
        kind = step.join_type.upper()
        if kind not in ("INNER", "LEFT", "RIGHT", "FULL"):
            raise ValueError(f"step '{step.id}': '{step.join_type}' is not a join type")
        pairs: List[tuple] = []
        for field in step.output_fields or [AllColumnsFrom(all_from=step.left),
                                            AllColumnsFrom(all_from=step.right)]:
            if isinstance(field, AllColumnsFrom):
                origin = relations.get(field.all_from)
                pairs += [(field.all_from, c) for c in (origin.columns if origin else [])]
                continue
            relation, _, name = str(field).rpartition(".")
            name = name.lower()
            if not relation:
                relation = step.left if name in left.columns else step.right
            elif relation not in (step.left, step.right):
                # "orders.total" after orders was filtered: it means the side made from orders
                sides = [side for side in (step.left, step.right)
                         if relation in _upstream(spec, side)]
                if not sides:
                    raise ValueError(f"step '{step.id}': '{field}' is not from either side "
                                     f"of the join")
                relation = next((side for side in sides if name in relations[side].columns),
                                sides[0])
            pairs.append((relation, name))
        keys = [(step.left, k) for k in left.keys]
        if kind != "LEFT":             # an empty right side cannot identify a LEFT row
            keys += [(step.right, k) for k in right.keys]
        chosen: Dict[str, str] = {}    # each column name once, the first one wins
        for relation, name in pairs + keys:
            chosen.setdefault(name, relation)
        # a later time period may use a time column the join's output_fields leave out
        needs_time, named = _time_needs(spec, step.id)
        sides = ((step.left, left), (step.right, right))
        for name in named:
            side = next((side for side, known in sides if name in known.columns), None)
            if side:
                chosen.setdefault(name, side)
        has_time = any(name in relations.get(relation, left).times
                       for name, relation in chosen.items())
        if needs_time and not has_time:
            for side, known in sides:          # the left side's own time first
                if known.times:
                    chosen.setdefault(known.times[0], side)
                    break
        selected = ", ".join(f"{_name(relation)}.{_name(name)}"
                             for name, relation in chosen.items())
        times = [name for name, relation in chosen.items()
                 if name in relations.get(relation, left).times]
        sql = (f"SELECT {selected}\n  FROM {_name(step.left)} {kind} JOIN {_name(step.right)}\n"
               f"  ON {_name(step.left)}.{_name(step.join_key.left)} = "
               f"{_name(step.right)}.{_name(step.join_key.right)}")
        return sql, _Relation(list(chosen), times,
                              list(dict.fromkeys(name for _, name in keys)),
                              left.sliding or right.sliding)

    def _anti_join(self, step: AntiJoinStep, relations):
        left = relations[step.left]
        match = f"r.{_name(step.join_key.right)} = l.{_name(step.join_key.left)}"
        over = ""
        if step.time_constraint:
            bound = step.time_constraint
            start = f"l.{_name(bound.left_field)}"
            end = f"{start} + {_interval(bound.window_minutes * 60)}"
            match += f" AND r.{_name(bound.right_field)} BETWEEN {start} AND {end}"
            # "nothing came within N minutes" is only known once the N minutes are over
            over = f"\n  AND {end} <= LOCALTIMESTAMP - {_interval(self._late(None))}"
        selected = ", ".join(f"l.{_name(c)}" for c in left.columns)
        return (f"SELECT {selected} FROM {_name(step.left)} AS l\n  WHERE NOT EXISTS "
                f"(SELECT 1 FROM {_name(step.right)} AS r WHERE {match}){over}", left)

    def _window(self, step: WindowAggregationStep, source: _Relation, waits: bool,
                since: Optional[str]):
        window = step.window
        time_column = _name(_time_column(step.id, source, window.watermark_field))
        clock = f"CAST({time_column} AS TIMESTAMP)"
        origin = _name(step.source)
        groups = [g.lower() for g in step.group_by]
        totals = [_aggregation(a, clock) for a in step.aggregations]
        names = WINDOW_COLUMNS + groups + [a.alias.lower() for a in step.aggregations]
        relation = _Relation(list(dict.fromkeys(names)), list(WINDOW_COLUMNS),
                             ["window_start"] + groups,
                             source.sliding or window.type == WindowType.SLIDING)
        late = self._late(window)

        if window.type == WindowType.SESSION:
            gap = _window_seconds(step.id, window.gap or window.size, window.unit, "gap")
            return self._grouped_by_session(origin, clock, gap, groups, totals, waits, since,
                                            late), relation

        size = _window_seconds(step.id, window.size, window.unit, "size")
        start = f"date_bin({_interval(size)}, {clock}, {_EPOCH})"
        rows = f"SELECT *, {start} AS __start FROM {origin} WHERE {time_column} IS NOT NULL"
        step_by = size
        if window.type == WindowType.SLIDING:
            step_by = _window_seconds(step.id, window.slide, window.slide_unit or window.unit,
                                      "slide")
            hops = -(-size // step_by)        # how many periods can cover one row
            if hops > 1000:
                raise ValueError(f"step '{step.id}': the slide is too small for the window size")
            first = f"date_bin({_interval(step_by)}, {clock}, {_EPOCH})"
            rows = (f"SELECT {origin}.*, hop.__start FROM {origin}\n"
                    f"    CROSS JOIN LATERAL (SELECT {first} - n * {_interval(step_by)} AS __start\n"
                    f"      FROM generate_series(0, {hops - 1}) AS n) AS hop\n"
                    f"    WHERE {time_column} IS NOT NULL AND {clock} < hop.__start + "
                    f"{_interval(size)}")

        end = f"__start + {_interval(size)}"
        having = []
        if waits:
            having.append(f"{end} <= LOCALTIMESTAMP - {_interval(late)}")
        if since and window.type == WindowType.SLIDING:
            # "still matching" means matching in a period that is current
            reach = late + (max(step_by, 2 * int(self._settings.poll_interval_seconds))
                            if waits else 0)
            having.append(f"{end} > LOCALTIMESTAMP - {_interval(reach)}")
        elif since:
            having.append(f"{end} > TIMESTAMP {sql_literal(since)}")
        selected = ["__start AS window_start", f"{end} AS window_end",
                    *map(_name, groups), *totals]
        sql = (f"SELECT {', '.join(selected)}\n  FROM (\n    {rows}\n  ) AS in_period\n"
               f"  GROUP BY {', '.join(['__start', *map(_name, groups)])}")
        if having:
            sql += f"\n  HAVING {' AND '.join(having)}"
        return sql, relation

    def _grouped_by_session(self, origin, clock, gap, keys, totals, waits, since, late) -> str:
        """Rows closer together than `gap` form one session, per key."""
        sessions = _sessions(origin, clock, gap, keys)
        end = f"MAX({clock}) + {_interval(gap)}"
        having = []
        if waits:
            having.append(f"{end} <= LOCALTIMESTAMP - {_interval(late)}")
        if since:
            having.append(f"{end} > TIMESTAMP {sql_literal(since)}")
        selected = [f"MIN({clock}) AS window_start", f"{end} AS window_end",
                    *map(_name, keys), *totals]
        sql = (f"SELECT {', '.join(selected)}\n  FROM {sessions}\n"
               f"  GROUP BY {', '.join(['__session', *map(_name, keys)])}")
        return sql + (f"\n  HAVING {' AND '.join(having)}" if having else "")

    def _deduplication(self, step: DeduplicationStep, source: _Relation):
        """The first row per key; with a window, the first per key in each period or session."""
        keys = [k.lower() for k in step.key]
        window = step.window
        declared = window.watermark_field if window else None
        order = declared if declared in source.columns else (source.times or source.columns)[0]
        origin, per = _name(step.source), list(map(_name, keys))
        relation = source._replace(keys=keys)
        if window and window.type == WindowType.SLIDING:
            raise ValueError(f"step '{step.id}': deduplication over a SLIDING window cannot be "
                             f"written as a query; use TUMBLING or SESSION")
        if window:
            clock = f"CAST({_name(_time_column(step.id, source, declared))} AS TIMESTAMP)"
            if window.type == WindowType.TUMBLING:
                size = _window_seconds(step.id, window.size, window.unit, "size")
                per.append(f"date_bin({_interval(size)}, {clock}, {_EPOCH})")
            else:
                gap = _window_seconds(step.id, window.gap or window.size, window.unit, "gap")
                origin = _sessions(origin, clock, gap, keys)
                per.append("__session")
        return (f"SELECT DISTINCT ON ({', '.join(per)}) {_names(source.columns)}\n  FROM {origin}\n"
                f"  ORDER BY {', '.join(per)}, {_name(order)}", relation)

    def _late(self, window: Optional[Window]) -> int:
        """How long to wait after a period ends for rows that are still being written."""
        declared = _lateness_seconds(window.allowed_lateness) if window else 0
        return max(int(self._settings.late_data_seconds), declared)


def _sessions(origin: str, clock: str, gap: int, keys: List[str]) -> str:
    """The rows of `origin`, each with the number of the session it belongs to."""
    partition = f"PARTITION BY {', '.join(map(_name, keys))} " if keys else ""
    return (f"(\n    SELECT *, SUM(__new) OVER ({partition}ORDER BY {clock}) AS __session\n"
            f"    FROM (\n      SELECT *, CASE WHEN {clock} - LAG({clock}) OVER "
            f"({partition}ORDER BY {clock})\n        <= {_interval(gap)} THEN 0 ELSE 1 END AS __new\n"
            f"      FROM {origin} WHERE {clock} IS NOT NULL\n    ) AS marked\n  ) AS numbered")


def _window_seconds(step_id: str, size: Optional[int], unit: TimeUnit, what: str) -> int:
    if not size or size <= 0:
        raise ValueError(f"step '{step_id}': the window needs a {what}")
    return int(size) * _SECONDS[unit]


def _aggregation(item, clock: str) -> str:
    function = item.function.value
    field = "*" if item.field == "*" else _name(item.field)
    if function == "COUNT_DISTINCT":
        expression = f"COUNT(DISTINCT {field})"
    elif function == "COUNT_IF":
        if not item.condition:
            raise ValueError(f"COUNT_IF '{item.alias}' has no condition")
        expression = f"COUNT({field}) FILTER (WHERE {postgres_expression(item.condition)})"
    elif function == "LAST":
        expression = f"(ARRAY_AGG({field} ORDER BY {clock} DESC))[1]"
    else:
        expression = f"{function}({field})"
    return f"{expression} AS {_name(item.alias)}"


def _time_column(step_id: str, source: _Relation, declared: Optional[str]) -> str:
    """The column that says when a row happened. Time periods cannot work without one."""
    if declared and declared.lower() in source.columns:
        return declared.lower()
    if source.times:
        return source.times[0]
    raise ValueError(f"step '{step_id}' has no timestamp column to use as event time")


def _upstream(spec: PipelineSpec, target: str) -> set:
    """`target` and everything it is made from."""
    found, todo = set(), [target]
    while todo:
        name = todo.pop()
        if name in found:
            continue
        found.add(name)
        step = spec.find_step(name)
        if step:
            todo += spec.upstream_of(step)
    return found


def _time_needs(spec: PipelineSpec, step_id: str):
    """(whether a step after this one needs a time column, the time columns they name)."""
    needed, named = False, []
    for step in spec.transforms:
        if step.id == step_id or step_id not in _upstream(spec, step.id):
            continue
        if isinstance(step, SessionWindowStep):
            declared, needs = step.watermark_field, True
        elif isinstance(step, (WindowAggregationStep, DeduplicationStep)) and step.window:
            declared, needs = step.window.watermark_field, True
        else:
            continue
        needed = needed or needs
        if declared:
            named.append(declared.lower())
    return needed, named


def _nearest_windows(spec: PipelineSpec, target: str) -> set:
    """The time-period steps closest before `target`."""
    step = spec.find_step(target)
    if step is None:
        return set()
    if isinstance(step, (WindowAggregationStep, SessionWindowStep)):
        return {step.id}
    return set().union(*(_nearest_windows(spec, name) for name in spec.upstream_of(step)))


def _steps_that_wait(spec: PipelineSpec) -> set:
    """
    Window steps that must stay silent until their period ends: an alert on a total being
    LOW would otherwise fire as each period begins, when every total is small.
    """
    if not any(sink.type in DELIVERY_SINK_TYPES or sink.type == "postgres_write"
               for sink in spec.sink):
        return set()
    waiting: set = set()
    for step in spec.transforms:
        if isinstance(step, FilterStep) and any(_is_low_test(c) for c in step.conditions):
            waiting |= _nearest_windows(spec, step.source)
    return waiting


def _is_low_test(condition: Condition) -> bool:
    if condition.expression and is_predicate(condition.expression):
        return bool(re.search(r"<(?!>)", _STRINGS.sub("''", condition.expression)))
    return condition.operator.value.startswith("LESS")
