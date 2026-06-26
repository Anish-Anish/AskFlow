"""
Test rows made to fit one question, so that a wrong pipeline gives a different answer.

The correct pipeline's own filters decide the values: for "quantity below 5" the rows hold
4, 5 and 6 as well as ordinary numbers. Without this, most questions would compare one empty
answer with another, which proves nothing.
"""
import random
import uuid
from datetime import timedelta
from decimal import Decimal, InvalidOperation

from sqlalchemy import text

from backend.pipeline.spec import FilterStep, Operator
from evaluation.fixtures import AS_OF, TestData

ROWS = 80
_NUMBERS = {"integer", "bigint", "smallint", "numeric", "double precision", "real"}
_WORDS = {"character varying", "text", "character"}
_ABOVE = {Operator.GREATER_THAN, Operator.NOT_EQUALS}


def _limits(spec) -> dict:
    """{column: its filter conditions}, from every filter in the pipeline."""
    found = {}
    for step in spec.transforms:
        for condition in step.conditions if isinstance(step, FilterStep) else []:
            found.setdefault(condition.field.split(".")[-1], []).append(condition)
    return found


def _near(condition, numeric: bool, rng):
    """(a value for this condition, found?). Mostly one that passes, sometimes just not."""
    if condition.operator in (Operator.IS_NULL, Operator.IS_NOT_NULL):
        wants_null = condition.operator == Operator.IS_NULL
        return None, wants_null == (rng.random() < 0.7)
    value = rng.choice(condition.values) if condition.values else condition.value
    if value is None or isinstance(value, (dict, list)):
        return None, False
    if not numeric:
        return str(value).strip("%"), rng.random() < 0.75
    try:
        limit = Decimal(str(value))
    except InvalidOperation:
        return None, False
    if condition.operator in _ABOVE:
        passes = limit + 1
    else:
        passes = limit - 1 if condition.operator == Operator.LESS_THAN else limit
    return (passes if rng.random() < 0.6 else limit + rng.choice((-1, 0, 1))), True


def _moments(limits: dict, rng) -> list:
    """
    When things happened. Few different times, so that a time window holds several rows, and
    some exactly as long ago as a limit in the pipeline ("for more than 24 hours").
    """
    ago = [rng.randint(1, 180) for _ in range(6)] + [rng.randint(180, 90000) for _ in range(4)]
    ago += [-rng.randint(60, 40000) for _ in range(2)]      # ahead: "expires next week"
    for condition in (c for found in limits.values() for c in found):
        if isinstance(condition.value, int) and 0 < condition.value < 1000:
            ago += [condition.value, condition.value * 60, condition.value * 1440]
    return [AS_OF - timedelta(minutes=minutes) for minutes in ago]


def _ordinary(column, row_number: int, moments: list, rng):
    """A value for a column that no filter mentions."""
    kind = column.data_type
    if kind in _NUMBERS:
        if column.is_primary_key:
            return row_number
        if column.name.endswith("_id"):
            return rng.randint(1, 6)                       # small, so that joins find a match
        return rng.randint(1, 10000 if kind == "numeric" else 100)
    if kind in _WORDS:
        return f"K{row_number}" if column.is_primary_key else rng.choice("ABCDEF")
    if kind == "boolean":
        return rng.random() < 0.5
    if kind == "uuid":
        return str(uuid.UUID(int=row_number if column.is_primary_key else rng.randint(1, 6)))
    if kind.startswith("timestamp") or kind == "date":
        return rng.choice(moments)
    return None


def rows_for(spec, tables: dict, seed: int) -> dict:
    """{table: rows} for every table the correct pipeline reads."""
    rng, limits, data = random.Random(seed), _limits(spec), {}
    moments = _moments(limits, rng)
    for name in spec.source.table_names():
        data[name] = []
        for number in range(1, ROWS + 1):
            row = {}
            for column in tables[name].columns:
                value, found = None, False
                if column.name in limits and rng.random() < 0.9:
                    value, found = _near(rng.choice(limits[column.name]),
                                         column.data_type in _NUMBERS, rng)
                    if column.data_type not in _NUMBERS | _WORDS | {"boolean"}:
                        found = found and value is None
                row[column.name] = value if found else _ordinary(column, number, moments, rng)
            data[name].append(row)
    return data


class FittedData(TestData):
    """Temporary tables that are filled again for each question."""

    def __init__(self, url: str, schema: str, seed: int):
        super().__init__(url, schema, seed)
        self._seed, self._filled = seed, ()
        with self._connection.begin():          # room for any value: these are only copies
            for table, column, kind in self._connection.execute(text(
                    "SELECT c.table_name, c.column_name, c.data_type "
                    "FROM information_schema.columns c "
                    "WHERE c.table_schema = (SELECT nspname FROM pg_namespace "
                    "WHERE oid = pg_my_temp_schema()) "
                    "AND c.data_type IN ('numeric', 'character varying')")).all():
                wide = "NUMERIC" if kind == "numeric" else "TEXT"
                self._connection.execute(text(
                    f'ALTER TABLE pg_temp."{table}" ALTER COLUMN "{column}" TYPE {wide}'))

    def fit(self, spec, tables: dict) -> None:
        data = rows_for(spec, tables, self._seed)
        with self._connection.begin():
            for name in {*self._filled, *data}:
                self._connection.execute(text(f'TRUNCATE pg_temp."{name}"'))
            for name, rows in data.items():
                columns = list(rows[0])
                self._connection.execute(text(
                    f'INSERT INTO pg_temp."{name}" ({", ".join(columns)}) '
                    f'VALUES ({", ".join(":" + c for c in columns)})'), rows)
        self._filled = tuple(data)
