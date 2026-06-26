"""
Thin clients for every server in the stack, one small class each.

    PostgresSchemaReader  reads live tables/columns, runs pipeline queries read-only
    ResultsStore          creates result tables in Postgres, keeps their rows, reads answers
    StoreWriter           writes rows back into a store table (the postgres_write sink)
    SlackClient           posts messages and pipeline alerts
    GitHubClient          commits approved pipeline YAML

Everything here only talks to a server; no business rules live in this file. What runs
the pipelines every few seconds is services/scheduler.py.
"""
import base64
import datetime as dt
import hashlib
import json
import logging
import re
from contextlib import contextmanager
from decimal import Decimal
from typing import Any, Dict, List, Optional

import requests
from psycopg2.extras import Json, execute_values
from pydantic import BaseModel
from sqlalchemy import create_engine, text

from backend.core.config import Settings, get_settings

logger = logging.getLogger(__name__)


class StackError(RuntimeError):
    """A server in the stack failed. Carries the service name so the API can say which."""

    def __init__(self, service: str, message: str):
        super().__init__(f"{service}: {message}")
        self.service = service
        self.message = message


def _request_json(service: str, method: str, url: str, timeout: float, **kwargs) -> Any:
    """One HTTP call with uniform error handling and JSON decoding."""
    try:
        response = requests.request(method, url, timeout=timeout, **kwargs)
    except requests.RequestException as error:
        raise StackError(service, f"{method} {url} failed: {error}") from error
    if response.status_code >= 400:
        raise StackError(service, f"{method} {url} returned {response.status_code}: "
                                  f"{response.text[:300]}")
    if not response.content:
        return None
    try:
        return response.json()
    except ValueError:
        return response.text


def _is_reachable(url: str, timeout: float = 3.0) -> bool:
    try:
        return requests.get(url, timeout=timeout).status_code < 500
    except requests.RequestException:
        return False


# ══════════════════════════════════════════════════════════════════════════════
#  POSTGRES — the source database
# ══════════════════════════════════════════════════════════════════════════════
class PostgresColumn(BaseModel):
    name: str
    data_type: str
    is_primary_key: bool = False
    generated_as: str = ""          # formula of a column Postgres calculates itself


class PostgresTable(BaseModel):
    name: str
    columns: List[PostgresColumn] = []

    def column_names(self) -> List[str]:
        return [column.name for column in self.columns]

    def has_column(self, name: str) -> bool:
        return any(column.name == name for column in self.columns)

    def describe(self) -> str:
        """One compact line, the form used in the model prompt."""
        return f"{self.name}({', '.join(f'{c.name} {c.data_type}' for c in self.columns)})"


# the monthly pieces of a partitioned table are not tables of their own
_TABLES_SQL = text("""
    SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') AND NOT c.relispartition
    ORDER BY c.relname
""")

_COLUMNS_SQL = text("""
    SELECT table_name, column_name, data_type, generation_expression
    FROM information_schema.columns
    WHERE table_schema = :schema AND table_name = ANY(:tables)
    ORDER BY table_name, ordinal_position
""")

_PRIMARY_KEYS_SQL = text("""
    SELECT tc.table_name, kcu.column_name
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
    WHERE tc.constraint_type = 'PRIMARY KEY'
      AND tc.table_schema = :schema AND tc.table_name = ANY(:tables)
""")


class PostgresSchemaReader:
    """Reads the live table layout of the operational database."""

    def __init__(self, settings: Settings):
        self._settings = settings
        self._schema = settings.postgres_schema
        self._engine = None          # created on first use, so importing needs no driver
        self._cache: Dict[str, PostgresTable] = {}

    def _get_engine(self):
        if self._engine is None:
            self._engine = create_engine(self._settings.postgres_url, pool_pre_ping=True)
        return self._engine

    def list_table_names(self) -> List[str]:
        return [row[0] for row in self._query(_TABLES_SQL, {"schema": self._schema})]

    def describe_tables(self, table_names: List[str]) -> Dict[str, PostgresTable]:
        """Columns of the given tables, keyed by table name. Missing tables are omitted."""
        wanted = [name for name in dict.fromkeys(table_names) if name]
        found = {name: self._cache.get(name) for name in wanted}
        missing = [name for name, table in found.items() if table is None]
        if missing:
            found.update(self._load(missing))
        return {name: table for name, table in found.items() if table is not None}

    def preview(self, sql: str) -> Dict[str, Any]:
        """Run one query for sample rows: read-only, with a time limit, then rolled back."""
        result = self.read_only(sql, timeout_seconds=5)
        return {"columns": result["columns"],
                "rows": [[_plain(value) for value in row] for row in result["rows"]]}

    def read_only(self, sql: str, timeout_seconds: int,
                  max_rows: Optional[int] = None) -> Dict[str, Any]:
        """
        Run one query that cannot change anything. Returns the column names, their type
        ids and the rows as Python values.
        """
        with self._read_only_cursor(timeout_seconds) as cursor:
            cursor.execute(sql)
            rows = cursor.fetchall() if max_rows is None else cursor.fetchmany(max_rows + 1)
            if max_rows is not None and len(rows) > max_rows:
                raise ValueError(f"the query returns more than {max_rows} rows; "
                                 f"make the pipeline filter or total more")
            return {"columns": [column[0] for column in cursor.description],
                    "types": [column[1] for column in cursor.description], "rows": rows}

    def query_types(self, sql: str) -> Dict[str, str]:
        """
        {column: Postgres type} of a query, without reading rows. Postgres plans the whole
        query for this, so it also proves the query is one it can run.
        """
        with self._read_only_cursor(10) as cursor:
            cursor.execute(f"SELECT * FROM (\n{sql}\n) AS pipeline LIMIT 0")
            columns = [(column[0], column[1]) for column in cursor.description]
            types = {}
            for name, type_id in columns:
                cursor.execute("SELECT format_type(%s, NULL)", (type_id,))
                types[name] = cursor.fetchone()[0]
            return types

    def now(self) -> str:
        """The database's own clock time, the one rows without a time zone are written in."""
        rows = self._query(text("SELECT LOCALTIMESTAMP"), {})
        return rows[0][0].isoformat(sep=" ")

    def recent_rows(self, table_name: str, time_column: str, limit: int) -> List[Dict[str, Any]]:
        """The rows of a table changed most recently, newest first."""
        result = self.read_only(
            f"SELECT * FROM {_quoted(self._schema)}.{_quoted(table_name)} "
            f"WHERE {_quoted(time_column)} IS NOT NULL "
            f"ORDER BY {_quoted(time_column)} DESC LIMIT {int(limit)}", timeout_seconds=5)
        return [dict(zip(result["columns"], row)) for row in result["rows"]]

    @contextmanager
    def _read_only_cursor(self, timeout_seconds: int):
        connection = None
        try:
            connection = self._get_engine().raw_connection()
            cursor = connection.cursor()
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute(f"SET LOCAL statement_timeout = {int(timeout_seconds * 1000)}")
            yield cursor
        except ValueError:
            raise
        except Exception as error:
            raise StackError("postgres", str(error).strip().split("\n")[0]) from error
        finally:
            if connection is not None:
                connection.rollback()
                connection.close()

    def is_reachable(self) -> bool:
        try:
            self._query(text("SELECT 1"), {})
            return True
        except StackError:
            return False

    def clear_cache(self) -> None:
        self._cache.clear()

    def _load(self, table_names: List[str]) -> Dict[str, PostgresTable]:
        params = {"schema": self._schema, "tables": table_names}
        primary_keys: Dict[str, set] = {}
        for table_name, column_name in self._query(_PRIMARY_KEYS_SQL, params):
            primary_keys.setdefault(table_name, set()).add(column_name)

        grouped: Dict[str, List[PostgresColumn]] = {}
        for table_name, column_name, data_type, formula in self._query(_COLUMNS_SQL, params):
            grouped.setdefault(table_name, []).append(PostgresColumn(
                name=column_name, data_type=data_type, generated_as=formula or "",
                is_primary_key=column_name in primary_keys.get(table_name, set())))
        loaded = {table_name: PostgresTable(name=table_name, columns=columns)
                  for table_name, columns in grouped.items()}
        self._cache.update(loaded)
        return loaded

    def _query(self, statement, params: dict) -> List[tuple]:
        try:
            with self._get_engine().connect() as connection:
                return list(connection.execute(statement, params).fetchall())
        except Exception as error:
            raise StackError("postgres", str(error)) from error


# ══════════════════════════════════════════════════════════════════════════════
#  RESULTS — the Postgres schema pipeline output lands in
# ══════════════════════════════════════════════════════════════════════════════
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
#: two columns every results table has, for updating it in place; never shown
ROW_KEY, ROW_HASH = "_row_key", "_row_hash"
_HIDDEN = (ROW_KEY, ROW_HASH)
_TYPE = re.compile(r"[a-z][a-z0-9_ ]*(\[\])?")
_TABLE_COLUMNS_SQL = text("""
    SELECT a.attname, format_type(a.atttypid, NULL)
    FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :schema AND c.relname = :table AND a.attnum > 0 AND NOT a.attisdropped
    ORDER BY a.attnum
""")


def is_identifier(name: str) -> bool:
    """True for a plain table or column name, safe to place in SQL."""
    return bool(_IDENTIFIER.fullmatch(name or ""))


def _quoted(name: str) -> str:
    """A name quoted for SQL, lower-cased the way Postgres reads an unquoted name."""
    if not is_identifier(name):
        raise StackError("results", f"'{name}' is not a valid table or column name")
    return f'"{name.lower()}"'


_COMPARE = {"EQUALS": "=", "NOT_EQUALS": "<>", "GREATER_THAN": ">",
            "GREATER_THAN_OR_EQUALS": ">=", "LESS_THAN": "<", "LESS_THAN_OR_EQUALS": "<="}


def _where(filters: Optional[list], params: dict,
           expressions: Optional[Dict[str, str]] = None) -> List[str]:
    """SQL for (column, operator, value) filters. The values are bound, never pasted in."""
    clauses = []
    for column, operator, value in filters or []:
        name = f"f{len(params)}"
        params[name] = value
        target = (expressions or {}).get(column) or _quoted(column)
        if operator in ("IN", "NOT_IN"):
            clause = f"{target} = ANY(:{name})"
            clauses.append(clause if operator == "IN" else f"NOT ({clause})")
        else:
            clauses.append(f"{target} {_COMPARE[operator]} :{name}")
    return clauses


def _top(top: list, limit: int) -> tuple:
    """(ORDER BY, LIMIT) for a "top N" of (column, "DESC" or "ASC", N)."""
    column, direction, count = top
    direction = "ASC" if direction == "ASC" else "DESC"
    return f" ORDER BY {_quoted(column)} {direction} NULLS LAST", min(int(limit), int(count))


def _plain(value: Any) -> Any:
    """A database value in a form JSON can carry."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, dt.timedelta):
        return str(value)
    return value


def keyed_rows(rows: List[tuple], width: int, key_count: int, one_per_key: bool = False,
               order_at: Optional[int] = None) -> Dict[str, list]:
    """
    {row key: the row's values} from a sink query's rows: `width` values, then `key_count`
    identifying ones (none: the whole row identifies it). The same data always gives the
    same keys, which is what makes writing it again change nothing.
    """
    def encoded(values) -> str:
        return json.dumps([_plain(v) for v in values], default=str, sort_keys=True)

    if order_at is not None:          # so that the later row is the one an UPSERT keeps
        rows = sorted(rows, key=lambda r: (r[order_at] is not None, str(r[order_at]), encoded(r)))
    else:
        rows = sorted(rows, key=encoded)
    found: Dict[str, list] = {}
    repeats: Dict[str, int] = {}
    for row in rows:
        key = encoded(row[width:width + key_count] if key_count else row[:width])
        if not one_per_key:
            repeats[key] = repeats.get(key, 0) + 1
            if repeats[key] > 1:
                key = f"{key}#{repeats[key]}"
        found[key] = list(row[:width])
    return found


class ResultsStore:
    """Creates the result tables, keeps their rows up to date, and reads them for answers."""

    def __init__(self, settings: Settings):
        self._settings = settings
        self._schema = settings.results_schema.lower()
        self._engine = None

    def ensure_table(self, table: str, columns: Dict[str, str]) -> str:
        """
        Create the table if it is missing and return 'schema.table'. `columns` is
        {name: Postgres type}. An existing table is never altered: if its layout does not
        fit, this fails.
        """
        schema, name = _quoted(self._schema), table.lower()
        wanted = {column.lower(): kind for column, kind in columns.items()}
        bad = next((kind for kind in wanted.values() if not _TYPE.fullmatch(kind)), None)
        if bad:
            raise StackError("results", f"cannot store a column of type '{bad}'")
        definitions = [f"{_quoted(column)} {kind}" for column, kind in wanted.items()]
        definitions += [f"{ROW_KEY} text PRIMARY KEY", f"{ROW_HASH} text NOT NULL"]
        self._run(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        self._run(f"CREATE TABLE IF NOT EXISTS {schema}.{_quoted(name)} "
                  f"({', '.join(definitions)})")
        existing = dict(self._run(_TABLE_COLUMNS_SQL,
                                  {"schema": self._schema, "table": name})["rows"])
        if existing != {**wanted, ROW_KEY: "text", ROW_HASH: "text"}:
            raise StackError("results", f"{self._schema}.{name} already exists with a different "
                                        f"layout; use another table name or drop the old table")
        return f"{self._schema}.{name}"

    def sync(self, full_table_name: str, columns: Dict[str, str],
             rows: Dict[str, list]) -> Dict[str, int]:
        """
        Make the table hold exactly `rows` ({row key: values}), in one transaction, so a
        reader never sees it half done. Only new and changed rows are written, so running
        it again with the same rows writes nothing.
        """
        table = f"{_quoted(self._schema)}.{_quoted(self._table_of(full_table_name))}"
        names = [_quoted(column) for column in columns]
        json_columns = [kind in ("json", "jsonb") for kind in columns.values()]
        hashes = {key: hashlib.md5(json.dumps([_plain(v) for v in values],
                                              default=str).encode()).hexdigest()
                  for key, values in rows.items()}
        with self._cursor() as cursor:
            cursor.execute(f"SELECT {ROW_KEY}, {ROW_HASH} FROM {table} FOR UPDATE")
            stored = dict(cursor.fetchall())
            gone = [key for key in stored if key not in rows]
            if gone:
                cursor.execute(f"DELETE FROM {table} WHERE {ROW_KEY} = ANY(%s)", (gone,))
            changed = [
                [Json(v) if is_json and v is not None else v
                 for v, is_json in zip(values, json_columns)] + [key, hashes[key]]
                for key, values in rows.items() if stored.get(key) != hashes[key]]
            if changed:
                targets = [*names, ROW_KEY, ROW_HASH]
                updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in [*names, ROW_HASH])
                execute_values(cursor, f"INSERT INTO {table} ({', '.join(targets)}) VALUES %s "
                                       f"ON CONFLICT ({ROW_KEY}) DO UPDATE SET {updates}", changed)
        return {"written": len(changed), "deleted": len(gone), "total": len(rows)}

    @contextmanager
    def lock(self, name: str):
        """
        Yields True if this process may work on `name` now, False if another one is. Keeps
        two server processes from running the same pipeline at once.
        """
        connection = self._get_engine().raw_connection()
        cursor = connection.cursor()
        try:
            cursor.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (name,))
            held = cursor.fetchone()[0]
            connection.commit()
            try:
                yield held
            finally:
                if held:
                    cursor.execute("SELECT pg_advisory_unlock(hashtext(%s))", (name,))
                    connection.commit()
        finally:
            connection.close()

    @contextmanager
    def _cursor(self):
        """A database cursor in one transaction: committed on success, else rolled back."""
        connection = None
        try:
            connection = self._get_engine().raw_connection()
            cursor = connection.cursor()
            cursor.execute("SET LOCAL statement_timeout = %s",
                           (int(self._settings.query_timeout_seconds * 1000),))
            yield cursor
            connection.commit()
        except Exception as error:
            if connection is not None:
                connection.rollback()
            raise StackError("results", str(error).strip().split("\n")[0]) from error
        finally:
            if connection is not None:
                connection.close()

    def _get_engine(self):
        if self._engine is None:
            self._engine = create_engine(self._settings.postgres_url, pool_pre_ping=True)
        return self._engine

    def fetch_rows(self, full_table_name: str, limit: int = 50,
                   narrowed: Optional[dict] = None) -> Dict[str, Any]:
        """The rows of a results table, newest time period first (or the "top N")."""
        table = self._table_of(full_table_name)
        narrowed, params = narrowed or {}, {}
        clauses = _where(narrowed.get("filters"), params)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        columns = [row[1] for row in self._run(
            _COLUMNS_SQL, {"schema": self._schema, "tables": [table]})["rows"]]
        shown = [name for name in columns if name not in _HIDDEN]      # internal, not data
        order = " ORDER BY window_end DESC" if "window_end" in columns else ""
        if narrowed.get("top"):
            order, limit = _top(narrowed["top"], limit)
        selected = ", ".join(map(_quoted, shown)) or "*"
        return self._run(f"SELECT {selected} FROM {_quoted(self._schema)}.{_quoted(table)}"
                         f"{where}{order} LIMIT :limit", {**params, "limit": int(limit)})

    def fetch_rolling(self, full_table_name: str, groups: List[str], totals: List[tuple],
                      minutes: int, limit: int = 50,
                      narrowed: Optional[dict] = None) -> Dict[str, Any]:
        """Add up one-minute rows over the last `minutes`, one row per group."""
        table = self._table_of(full_table_name)
        selected = [_quoted(name) for name in groups]
        added_up = {}
        for name, how in totals:
            if how == "avg":
                added_up[name] = (f"SUM({_quoted(name + '__sum')}) / NULLIF(SUM("
                                  f"{_quoted(name + '__count')}), 0)")
            else:
                function = {"min": "MIN", "max": "MAX"}.get(how, "SUM")
                added_up[name] = f"{function}({_quoted(name)})"
            selected.append(f"{added_up[name]} AS {_quoted(name)}")
        narrowed, params = narrowed or {}, {}
        rows = ["window_end > LOCALTIMESTAMP - make_interval(mins => :minutes)",
                *_where(narrowed.get("filters"), params)]
        sums = _where(narrowed.get("totals"), params, added_up)
        grouping = f" GROUP BY {', '.join(map(_quoted, groups))}" if groups else ""
        having = f" HAVING {' AND '.join(sums)}" if sums else ""
        order = f" ORDER BY {len(groups) + 1} DESC NULLS LAST"
        if narrowed.get("top"):
            order, limit = _top(narrowed["top"], limit)
        # window_end is written as the database's own clock time, so compare with that
        result = self._run(
            f"SELECT {', '.join(selected)} FROM {_quoted(self._schema)}.{_quoted(table)} "
            f"WHERE {' AND '.join(rows)}{grouping}{having}{order} LIMIT :limit",
            {**params, "minutes": int(minutes), "limit": int(limit)})
        result["rows"] = [row for row in result["rows"]
                          if any(value is not None for value in row[len(groups):])]
        return result

    def spelling(self, full_table_name: str, column: str, value: str) -> Optional[str]:
        """How a results table writes a text value ("South" -> "SOUTH"), if it has it."""
        table = self._table_of(full_table_name)
        rows = self._run(
            f"SELECT DISTINCT {_quoted(column)} FROM {_quoted(self._schema)}.{_quoted(table)} "
            f"WHERE lower({_quoted(column)}) = lower(:value) LIMIT 2", {"value": value})["rows"]
        return rows[0][0] if len(rows) == 1 else None

    def _table_of(self, full_table_name: str) -> str:
        """The table part of 'schema.table'. Only the results schema may be read."""
        schema, _, table = full_table_name.rpartition(".")
        if schema.lower() != self._schema or not is_identifier(table):
            raise StackError("results", f"'{full_table_name}' is not a results table")
        return table.lower()

    def _run(self, statement, params: Optional[dict] = None) -> Dict[str, Any]:
        """Execute one statement; returns {"columns": [...], "rows": [[...], ...]}."""
        if isinstance(statement, str):
            statement = text(statement)
        try:
            with self._get_engine().begin() as connection:
                result = connection.execute(statement, params or {})
                if not result.returns_rows:
                    return {"columns": [], "rows": []}
                return {"columns": list(result.keys()),
                        "rows": [[_plain(value) for value in row] for row in result]}
        except Exception as error:
            raise StackError("results", str(error)) from error


class StoreWriter:
    """Writes one row into a store table, for a pipeline's postgres_write sink."""

    def __init__(self, settings: Settings):
        self._settings = settings
        self._engine = None

    def write(self, table: str, values: Dict[str, Any], mode: str,
              match_key: Optional[List[str]] = None) -> None:
        """INSERT, UPDATE (by match_key) or UPSERT (update, else insert). Values are bound."""
        target = f"{_quoted(self._settings.postgres_schema)}.{_quoted(table)}"
        names = list(values)
        params = {f"v{i}": Json(v) if isinstance(v, dict) else v
                  for i, v in enumerate(values.values())}
        insert = (f"INSERT INTO {target} ({', '.join(map(_quoted, names))}) "
                  f"VALUES ({', '.join(f':v{i}' for i in range(len(names)))})")
        keys = [key.lower() for key in match_key or []]
        missing = [key for key in keys if key not in names]
        if mode in ("UPDATE", "UPSERT") and (not keys or missing):
            raise StackError("postgres", f"writing into {table} needs a match_key that is one "
                                         f"of the written columns")
        try:
            if self._engine is None:
                self._engine = create_engine(self._settings.postgres_url, pool_pre_ping=True)
            with self._engine.begin() as connection:
                if mode in ("UPDATE", "UPSERT"):
                    changes = ", ".join(f"{_quoted(n)} = :v{i}" for i, n in enumerate(names)
                                        if n not in keys)
                    where = " AND ".join(f"{_quoted(n)} = :v{names.index(n)}" for n in keys)
                    if not changes:
                        return
                    updated = connection.execute(
                        text(f"UPDATE {target} SET {changes} WHERE {where}"), params).rowcount
                    if updated or mode == "UPDATE":
                        return
                connection.execute(text(insert), params)
        except Exception as error:
            raise StackError("postgres", str(error).split("\n")[0]) from error


# ══════════════════════════════════════════════════════════════════════════════
#  SLACK and GITHUB
# ══════════════════════════════════════════════════════════════════════════════
class SlackClient:
    """Posts messages through Slack incoming webhooks."""

    def __init__(self, settings: Settings):
        self._webhooks = {
            "business": settings.slack_webhook_url,
            "engineers": settings.slack_webhook_engineers or settings.slack_webhook_url,
        }
        self._timeout = settings.http_timeout_seconds

    def tell(self, audience: str, message: str) -> bool:
        """Message "business" users or "engineers". False when Slack is not set up."""
        webhook_url = self._webhooks[audience]
        return bool(webhook_url) and self.post_to_webhook(webhook_url, message)

    def post_to_webhook(self, webhook_url: str, message: str) -> bool:
        # Slack reads <...> as a command such as <!channel>. A question is only ever text.
        safe = message.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        try:
            return requests.post(webhook_url, json={"text": safe},
                                 timeout=self._timeout).status_code < 400
        except requests.RequestException as error:
            # the address is a secret, so it is kept out of the error text
            raise StackError("slack", f"could not post ({type(error).__name__})") from error

    def is_set_up(self) -> bool:
        # a webhook can only be tried by posting to it, so this is all that is checked
        return bool(self._webhooks["business"])


class GitHubClient:
    """Commits approved pipeline YAML, so the repository is the record of what ran."""

    def __init__(self, settings: Settings):
        self._settings = settings
        self._timeout = settings.http_timeout_seconds
        self._headers = {"Authorization": f"Bearer {settings.github_token}",
                         "Accept": "application/vnd.github+json"}

    def file_path(self, pipeline_name: str) -> str:
        return f"pipelines/{pipeline_name}.yaml"

    def commit_pipeline(self, pipeline_name: str, yaml_text: str, message: str) -> str:
        """Create or update pipelines/<name>.yaml. Returns the commit SHA, or "" if unused."""
        if not self._settings.github_token:
            return ""                     # GitHub only keeps a record; it is not needed to run
        path = self.file_path(pipeline_name)
        payload = {
            "message": message,
            "content": base64.b64encode(yaml_text.encode("utf-8")).decode("ascii"),
            "branch": self._settings.github_branch,
        }
        existing_sha = self._current_sha(path)
        if existing_sha:
            payload["sha"] = existing_sha     # GitHub needs this to overwrite a file
        response = _request_json("github", "PUT", self._contents_url(path), self._timeout,
                                 headers=self._headers, json=payload) or {}
        commit_sha = (response.get("commit") or {}).get("sha", "")
        if not commit_sha:
            raise StackError("github", "commit response contained no sha")
        return commit_sha

    def is_reachable(self) -> bool:
        # without a token nothing can be committed, so do not call it connected
        return bool(self._settings.github_token) and _is_reachable(
            "https://api.github.com/rate_limit")

    def _current_sha(self, path: str) -> Optional[str]:
        try:
            response = _request_json("github", "GET", self._contents_url(path), self._timeout,
                                     headers=self._headers,
                                     params={"ref": self._settings.github_branch}) or {}
            return response.get("sha")
        except StackError:
            return None

    def _contents_url(self, path: str) -> str:
        return (f"https://api.github.com/repos/{self._settings.github_owner}/"
                f"{self._settings.github_repo}/contents/{path}")


# ── one instance of each, shared by the whole process ────────────────────────
_settings = get_settings()

postgres_schema = PostgresSchemaReader(_settings)
results_store = ResultsStore(_settings)
store_writer = StoreWriter(_settings)
slack = SlackClient(_settings)
github = GitHubClient(_settings)
