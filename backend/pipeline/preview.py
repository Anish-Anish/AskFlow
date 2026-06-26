"""
Sample result rows before anyone approves a pipeline.

The query is the one the scheduler will run (pipeline/postgres_sql.py), over the store data
as it is now. It only reads, and returns the first few rows of what the answer would show.
"""
import re
from typing import Optional, Tuple

from backend.core.config import get_settings
from backend.pipeline import rolling
from backend.pipeline.postgres_sql import BuiltPipeline, PostgresCompiler
from backend.pipeline.spec import PipelineSpec
from backend.services.stack_clients import is_identifier

PREVIEW_ROWS = 20


def _name(value: str) -> str:
    if not is_identifier(value):
        raise ValueError(f"'{value}' is not a plain name")
    return value.lower()


def preview_sql(spec: PipelineSpec, built: BuiltPipeline, schema: str,
                period_minutes: Optional[int] = None, as_of: Optional[str] = None,
                limit: Optional[int] = PREVIEW_ROWS,
                top: Optional[list] = None) -> Tuple[str, str]:
    """
    (query, note about what it shows). Raises ValueError if it cannot be previewed.

    The evaluation passes `as_of` to fix what "now" means, and `limit=None` for every row.
    """
    compiler = PostgresCompiler(get_settings())
    parts, relations = compiler.with_parts(spec, built.tables, spec.sink[0].source, schema)
    source = f'"{_name(spec.sink[0].source)}"'
    note = "From the store data as it is now."
    plan = rolling.answer_columns(spec) if period_minutes else None
    if plan:
        groups, totals = plan
        selected = [_name(g) for g in groups]
        for column, how in totals:
            column = _name(column)
            if how == "avg":
                selected.append(f"SUM({column}__sum) / NULLIF(SUM({column}__count), 0) AS {column}")
            else:
                function = {"min": "MIN", "max": "MAX"}.get(how, "SUM")
                selected.append(f"{function}({column}) AS {column}")
        grouping = f" GROUP BY {', '.join(map(_name, groups))}" if groups else ""
        final = (f"SELECT {', '.join(selected)} FROM {source} WHERE window_end > "
                 f"LOCALTIMESTAMP - make_interval(mins => {int(period_minutes)}){grouping}")
        note = f"The last {rolling.period_words(period_minutes)} of the store data."
        if top:                          # ranked after adding up, as the answer is
            column, order, count = top
            direction = "ASC" if order == "ASC" else "DESC"
            final += f" ORDER BY {_name(column)} {direction} NULLS LAST"
            limit = min(limit or int(count), int(count))
    else:
        columns = ", ".join(f'"{c}"' for c in relations[spec.sink[0].source].columns)
        final = f"SELECT {columns} FROM {source} ORDER BY 1 DESC"

    sql = f"WITH {', '.join(parts)} {final}" + (f" LIMIT {int(limit)}" if limit else "")
    if as_of:
        sql = re.sub(r"\bLOCALTIMESTAMP\b", f"TIMESTAMP '{as_of}'", sql)
        sql = re.sub(r"\bCURRENT_DATE\b", f"DATE '{as_of[:10]}'", sql, flags=re.I)
    return sql, note
