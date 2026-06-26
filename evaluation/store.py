"""
Every evaluation run is kept in Postgres: one row per run, one per question.

By default it uses a database of its own, `megastore_eval`, on the store's Postgres server,
created on first use. EVAL_DB_URL points it somewhere else.
"""
import os
from datetime import datetime, timezone

from sqlalchemy import (
    JSON, Boolean, Column, DateTime, Float, ForeignKey, Integer, String, Text, create_engine,
    text,
)
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, declarative_base

Base = declarative_base()


class Run(Base):
    __tablename__ = "eval_runs"

    id = Column(Integer, primary_key=True)
    started_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    # model, benchmark, judge-check, self-check or contract
    source = Column(String(30), nullable=False)
    model_name = Column(String(120), default="")
    golden_version = Column(String(16), default="")
    total = Column(Integer, default=0)
    correct = Column(Integer, default=0)
    score = Column(Float, default=0.0)                 # correct / total
    passed_gate = Column(Boolean)
    summary = Column(JSON)


class Result(Base):
    __tablename__ = "eval_results"

    id = Column(Integer, primary_key=True)
    run_id = Column(Integer, ForeignKey("eval_runs.id"), index=True, nullable=False)
    case_id = Column(String(40), index=True)
    attempt = Column(Integer, default=1)               # which repeat of the question
    category = Column(String(30))
    question = Column(Text)
    correct = Column(Boolean)
    layers = Column(JSON)                              # {layer: passed, failed or not run}
    problem = Column(Text)
    flagged = Column(Boolean)                          # the app's own checks warned
    corrections = Column(Integer, default=0)           # retries the model needed
    generation_ms = Column(Integer, default=0)
    replies = Column(JSON)                             # exactly what the model sent
    pipeline_yaml = Column(Text)


def database_url(store_url: str) -> str:
    return os.environ.get("EVAL_DB_URL") or make_url(store_url).set(
        database="megastore_eval").render_as_string(hide_password=False)


def open_database(url: str):
    """An engine with the tables ready; the database is created if it is missing."""
    target = make_url(url)
    if target.get_backend_name() == "postgresql":
        server = create_engine(target.set(database="postgres"), isolation_level="AUTOCOMMIT")
        with server.connect() as connection:
            if not connection.scalar(text("SELECT 1 FROM pg_database WHERE datname = :name"),
                                     {"name": target.database}):
                connection.execute(text(f'CREATE DATABASE "{target.database}"'))
        server.dispose()
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    return engine


def save(engine, run: Run, results: list) -> int:
    with Session(engine, expire_on_commit=False) as session, session.begin():
        session.add(run)
        session.flush()
        for row in results:
            session.add(Result(run_id=run.id, **row))
    return run.id


def previous_run(engine, source: str, golden_version: str, model_name: str = None):
    """The last comparable run and its {case id: correct}, or (None, {})."""
    with Session(engine, expire_on_commit=False) as session:
        query = session.query(Run).filter(Run.source == source,
                                          Run.golden_version == golden_version)
        if model_name:
            query = query.filter(Run.model_name == model_name)
        run = query.order_by(Run.id.desc()).first()
        if run is None:
            return None, {}
        passed = {}
        for row in session.query(Result).filter(Result.run_id == run.id):
            passed[row.case_id] = passed.get(row.case_id, True) and bool(row.correct)
        return run, passed


def latest_by_model(engine, source: str, golden_version: str) -> list:
    """The newest run of each model on the same questions, oldest first."""
    with Session(engine, expire_on_commit=False) as session:
        runs = (session.query(Run).filter(Run.source == source,
                                          Run.golden_version == golden_version)
                .order_by(Run.id).all())
    return sorted({run.model_name: run for run in runs}.values(), key=lambda run: run.id)


def results_of(engine, run_id: int) -> list:
    with Session(engine, expire_on_commit=False) as session:
        return session.query(Result).filter(Result.run_id == run_id).order_by(Result.id).all()


def add_verdicts(engine, run_id: int, summary: dict, verdicts: dict) -> None:
    """Keep the judge's opinion beside each answer it read. JSON is replaced, not edited."""
    with Session(engine) as session, session.begin():
        run = session.get(Run, run_id)
        run.summary = {**run.summary, "judge": summary}
        for row in session.query(Result).filter(Result.run_id == run_id):
            if row.case_id in verdicts:
                row.layers = {**row.layers, "judge": verdicts[row.case_id]}


def recent_runs(engine, limit: int = 10) -> list:
    with Session(engine, expire_on_commit=False) as session:
        return session.query(Run).order_by(Run.id.desc()).limit(limit).all()
