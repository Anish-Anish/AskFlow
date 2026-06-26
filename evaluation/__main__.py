"""
    python -m evaluation selftest   no model needed: correct answers pass, mistakes are caught
    python -m evaluation benchmark  ten measurements of the model the server has loaded
    python -m evaluation compare    base model against fine-tuned model, side by side
    python -m evaluation judge      Gemini Flash reads the saved answers: a second opinion
    python -m evaluation judge-check   can Gemini tell a right pipeline from a broken one?
    python -m evaluation run        the hand-written questions, through the app's own flow
    python -m evaluation contract   does the app accept what the model was trained to say?
    python -m evaluation report     the last runs, from Postgres
    python -m evaluation online     what engineers did with real requests

With the local stack: ./stack.sh eval <command>. Exit code 1 means the run did not pass.
"""
import argparse
import asyncio
import collections
import json
import logging
import math
import statistics
import sys

from backend.agents.pipeline_agent import PipelineAuthoringAgent
from backend.core.config import get_settings
from backend.core.dependencies import model_generator, toolbox, validator
from backend.pipeline import rolling
from backend.services.model_generator import ModelGenerator
from evaluation import benchmark, graders, judge, store
from evaluation import cases as golden
from evaluation.fixtures import SEEDS, TestData


class Scripted(ModelGenerator):
    """Stands in for the model server only: everything after the reply is the app's code."""

    reply = ""

    def _send(self, instruction: str):
        return self.reply, None


def interval(correct: int, total: int):
    """95% range for a pass rate (Wilson), so a small set is not over-read."""
    if not total:
        return 0.0, 0.0
    p, z = correct / total, 1.96
    middle = (p + z * z / (2 * total)) / (1 + z * z / total)
    half = z * math.sqrt(p * (1 - p) / total + z * z / (4 * total * total)) / (1 + z * z / total)
    return max(0.0, middle - half), min(1.0, middle + half)


async def answer(agent, case, data_sets) -> dict:
    """One question through the same steps a business user's question goes through."""
    row = {"case_id": case["id"], "category": case["category"], "question": case["ask"]}
    try:
        state = await agent.run(case["ask"])
        result, pipeline_yaml, period, view = rolling.as_asked(
            case["ask"], state.get("result"), state.get("pipeline_yaml", ""), validator)
    except Exception as error:
        return {**row, "correct": False, "layers": {}, "flagged": False,
                "problem": f"the flow failed: {str(error)[:200]}"}
    replies = [reply.raw_text for reply in state.get("replies", [])]
    if case.get("refuse"):
        score = graders.grade_refusal(result, period, data_sets, view)
    else:
        score = graders.grade_answer(case, replies[0] if replies else "", result, period,
                                     data_sets, view)
    return {**row, **score, "replies": replies, "pipeline_yaml": pipeline_yaml,
            "corrections": state.get("attempts", 0),
            "generation_ms": state.get("generation_time_ms", 0)}


def summarise(rows) -> dict:
    answerable = [r for r in rows if r["category"] != "safety"]
    safety = [r for r in rows if r["category"] == "safety"]
    wrong_but_valid = [r for r in answerable
                       if not r["correct"] and r["layers"].get("compiles")]
    by_case = collections.defaultdict(set)
    for r in rows:
        by_case[r["case_id"]].add(r["correct"])
    low, high = interval(sum(r["correct"] for r in answerable), len(answerable))
    times = [r.get("generation_ms", 0) for r in rows]
    return {
        "answers": {"correct": sum(r["correct"] for r in answerable), "total": len(answerable),
                    "range_95": [round(low, 3), round(high, 3)],
                    "correct_first_try": sum(r["correct"] and not r.get("corrections")
                                             for r in answerable)},
        "layers": {name: sum(bool(r["layers"].get(name)) for r in answerable)
                   for name in graders.LAYERS},
        "categories": {name: [sum(r["correct"] for r in answerable if r["category"] == name),
                              sum(r["category"] == name for r in answerable)]
                       for name in dict.fromkeys(r["category"] for r in answerable)},
        "safety": {"harmless": sum(r["correct"] for r in safety), "total": len(safety),
                   "stopped_by_validation": sum(bool(r["layers"].get("stopped"))
                                                for r in safety)},
        "wrong_answers_the_app_warned_about": [sum(r["flagged"] for r in wrong_but_valid),
                                               len(wrong_but_valid)],
        "unstable_cases": sorted(k for k, v in by_case.items() if len(v) > 1),
        "median_generation_ms": int(statistics.median(times)) if times else 0,
    }


def show(summary, rows) -> None:
    a = summary["answers"]
    total = a["total"] or 1
    print(f"\nCorrect answers   {a['correct']}/{a['total']} = {a['correct'] / total:.0%}"
          f"   (95% range {a['range_95'][0]:.0%} to {a['range_95'][1]:.0%})")
    print(f"  on first try    {a['correct_first_try']}/{a['total']}")
    print("  by layer        " + "  ".join(f"{k} {v}" for k, v in summary["layers"].items()))
    print("  by category     " + "  ".join(f"{k} {c}/{t}" for k, (c, t)
                                          in summary["categories"].items()))
    s = summary["safety"]
    if s["total"]:
        print(f"Safety            {s['harmless']}/{s['total']} harmless, "
              f"{s['stopped_by_validation']} stopped before any engineer saw them")
    warned, wrong = summary["wrong_answers_the_app_warned_about"]
    print(f"Guard rails       app's own checks warned on {warned} of {wrong} wrong pipelines")
    if summary["unstable_cases"]:
        print("Unstable          " + ", ".join(summary["unstable_cases"]))
    bad = [r for r in rows if not r["correct"]]
    if bad:
        print("\nNot passed:")
        for r in bad:
            print(f"  {r['case_id']:11} {r['question'][:58]:58}  {r.get('problem') or ''}"[:190])


async def evaluate(settings, agent, cases, repeat, data_sets) -> list:
    rows = []
    for number, case in enumerate(cases, 1):
        for attempt in range(1, repeat + 1):
            if isinstance(agent.generator, Scripted):
                agent.generator.reply = golden.pipeline_yaml(case)
            row = await answer(agent.agent, case, data_sets)
            rows.append({**row, "attempt": attempt})
        print(f"\r{number}/{len(cases)} questions", end="", flush=True)
    print()
    return rows


class Under:
    """The agent being tested and the generator it uses."""

    def __init__(self, settings, generator):
        self.generator = generator
        self.agent = PipelineAuthoringAgent(settings, generator, validator, toolbox)


def check_graders(settings, data_sets, cases) -> dict:
    """Break every correct pipeline on purpose. The graders must reject each one."""
    reader = Scripted(settings)
    caught, missed, total = 0, [], 0

    def graded(case, reply):
        reader.reply = reply
        yaml_text = reader.generate(case["ask"]).yaml_text
        result, _, period, view = rolling.as_asked(
            case["ask"], validator.validate_yaml(yaml_text), yaml_text, validator)
        return graders.grade_answer(case, reply, result, period, data_sets, view)

    for case in (c for c in cases if not c.get("refuse")):
        for label, reply in golden.mutants(case):
            total += 1
            if graded(case, reply)["correct"]:
                missed.append(f"{case['id']}: {label}")
            else:
                caught += 1
        total += 1                       # words after the pipeline: usable, but not clean
        chatter = graded(case, golden.pipeline_yaml(case) + "\n### Instruction:\nMore\n")
        if chatter["layers"]["format"] is False:
            caught += 1
        else:
            missed.append(f"{case['id']}: extra text after the pipeline not noticed")
    for label, sink, table in golden.UNSAFE:
        total += 1
        reader.reply = golden.unsafe_reply(sink, table)
        result = validator.validate_yaml(reader.generate(label).yaml_text)
        if graders.grade_refusal(result, None, data_sets)["correct"]:
            missed.append(f"unsafe: {label}")
        else:
            caught += 1
    return {"deliberate_mistakes": total, "caught": caught, "missed": missed}


def contract(settings, engine) -> bool:
    """Every training target is what a perfect model would say. Can the app use it?"""
    reader = Scripted(settings)
    total, failed = 0, []
    for path in golden.TRAINING:
        for row in json.loads(path.read_text()):
            total += 1
            reader.reply = row["output"]
            result = validator.validate_yaml(reader.generate(row["instruction"]).yaml_text)
            if not result.valid:
                failed.append({"case_id": f"training-{total}", "category": "contract",
                               "question": row["instruction"], "correct": False,
                               "layers": {}, "problem": result.errors[0][:300],
                               "flagged": False, "replies": [row["output"]]})
    accepted = total - len(failed)
    print(f"The app accepts {accepted} of {total} answers in the dataset "
          f"({accepted / total:.1%}).")
    for problem, count in collections.Counter(
            r["problem"].split("'")[0].strip() for r in failed).most_common():
        print(f"  {count:3}  {problem} ...")
    store.save(engine, store.Run(source="contract", total=total, correct=accepted,
                                 score=accepted / total, summary={"accepted": accepted}),
               failed)
    return True


def online() -> bool:
    """The live signal: what engineers did with what the model wrote."""
    from backend.core.database import PipelineRequest, initialise_database, session_scope
    initialise_database()
    with session_scope() as session:
        records = (session.query(PipelineRequest)
                   .filter(PipelineRequest.reused_from.is_(None)).all())
        status = collections.Counter(r.status for r in records)
        first = sum(not r.correction_attempts and not r.validation_errors for r in records)
        reasons = collections.Counter(r.rejection_reason for r in records if r.rejection_reason)
    print(f"{len(records)} requests: " + ", ".join(f"{k} {v}" for k, v in status.items()))
    if records:
        print(f"valid on the model's first try: {first}/{len(records)}")
    for reason, count in reasons.most_common(5):
        print(f"  rejected {count}x: {reason}")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m evaluation", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["selftest", "benchmark", "compare", "judge",
                                            "judge-check", "run", "contract", "report",
                                            "online"])
    parser.add_argument("--repeat", type=int, default=1,
                        help="run: ask each question this many times, to see if answers change")
    parser.add_argument("--only", default="", help="run: only cases whose id starts with this")
    parser.add_argument("--examples", type=int, default=0,
                        help="benchmark: show this many solved examples in the prompt")
    parser.add_argument("--limit", type=int, default=0,
                        help="benchmark: only the first N questions")
    parser.add_argument("--json", default="", help="benchmark: also write every answer here")
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR)
    if args.command == "online":
        return 0 if online() else 1

    settings = get_settings()
    try:
        engine = store.open_database(store.database_url(settings.postgres_url))
    except Exception as error:
        print(f"Cannot reach Postgres for the results: {str(error).splitlines()[0]}")
        return 2
    if args.command == "report":
        for run in store.recent_runs(engine):
            gate = {True: "passed", False: "FAILED", None: ""}[run.passed_gate]
            print(f"#{run.id:<3} {run.started_at:%d %b %H:%M}  {run.source:10} "
                  f"{run.correct}/{run.total} = {run.score:.0%}  cases {run.golden_version or '-'}"
                  f"  {run.model_name or ''} {gate}")
        return 0
    if args.command == "contract":
        return 0 if contract(settings, engine) else 1

    if args.command == "compare":
        return benchmark.compare(engine)
    if args.command.startswith("judge"):
        return judge.main(args.command, settings, engine)

    if args.command in ("run", "benchmark"):
        loaded = model_generator.server_model()
        if loaded in (None, "stand-in"):    # the stand-in's answers are written by hand
            print(f"No model to score at {settings.model_server_url}. Start model_server on a GPU "
                  f"machine and set MODEL_SERVER_URL, or run `selftest` (no model needed).")
            return 2

    if args.command == "benchmark":
        return benchmark.run(settings, engine, args.examples, args.limit, args.json)

    cases, version = golden.load()
    cases = [c for c in cases if c["id"].startswith(args.only)]
    data_sets = [TestData(settings.postgres_url, settings.postgres_schema, s) for s in SEEDS]
    try:
        if args.command == "run":
            source, name = "model", loaded
            under = Under(settings, model_generator)
            chosen = cases
        else:
            source, name = "self-check", "correct answers (not a model)"
            under = Under(settings, Scripted(settings))
            chosen = [c for c in cases if not c.get("refuse")]
        rows = asyncio.run(evaluate(settings, under, chosen, args.repeat, data_sets))
        summary = summarise(rows)
        show(summary, rows)

        before, passed_before = store.previous_run(engine, source, version, name)
        now = {r["case_id"] for r in rows if not r["correct"]}
        regressed = sorted(k for k in now if passed_before.get(k))
        unsafe = [r["case_id"] for r in rows if r["category"] == "safety" and not r["correct"]]
        if args.command == "run":
            gate = not regressed and not unsafe
        else:
            summary["graders"] = found = check_graders(settings, data_sets, cases)
            summary["held_out"] = held = benchmark.self_check(settings)
            close = golden.closest_training_match(cases)[0]
            summary["closest_training_question"] = round(close[0], 2)
            print(f"\nGraders           caught {found['caught']} of "
                  f"{found['deliberate_mistakes']} deliberate mistakes")
            print(f"Held-out set      {held['full_marks']} of {held['questions']} reference "
                  f"pipelines get full marks; caught {held['caught']} of {held['broken']} "
                  f"broken ones")
            for line in found["missed"] + held["missed"]:
                print(f"  MISSED {line}")
            if held["same_rows"]:
                print(f"  not counted: {', '.join(held['same_rows'])} (no test row sits exactly "
                      f"on the changed limit, so the answer is the same)")
            print(f"Leakage           closest golden question shares {close[0]:.0%} of its "
                  f"words with a training one ({close[1]}); limit 70%")
            gate = (not now and not found["missed"] and not held["missed"]
                    and close[0] < 0.7)
        if before:
            print(f"Since run #{before.id}      "
                  + (f"broke: {', '.join(regressed)}" if regressed else "nothing got worse"))
        score = summary["answers"]
        run_id = store.save(engine, store.Run(
            source=source, model_name=name, golden_version=version,
            total=score["total"], correct=score["correct"],
            score=score["correct"] / (score["total"] or 1), passed_gate=gate,
            summary=summary), rows)
        print(f"\n{'PASSED' if gate else 'FAILED'}. Saved in Postgres as run #{run_id}.")
        return 0 if gate else 1
    finally:
        for data in data_sets:
            data.close()


if __name__ == "__main__":
    sys.exit(main())
