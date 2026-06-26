"""
Calls the fine-tuned model server and builds the instructions it is asked to answer.

It speaks the HTTP contract of model_server/model_server.py. The stand-in used without a GPU
(model_server/stand_in.py) speaks the same one, so nothing here knows the difference:

    POST /generate  {"query": ..., "max_new_tokens": ..., "temperature": ...}
                    -> {"yaml": "...", "output_tokens": ...}
    GET  /health    -> {"ok": true, "model": "fine-tuned", "base" or "stand-in"}

The server builds the `### Instruction: / ### Response:` wrapper itself, so whatever we
put in `query` becomes the instruction.

Prompting rule: the first attempt sends the question exactly as a user typed it,
because that is the form the model was fine-tuned on. Schema context and validation
errors are only added when asking it to correct a pipeline it already got wrong.
"""
import logging
import re
import time
from typing import Dict, List, Optional, Tuple

import requests
from pydantic import BaseModel

from backend.core.config import Settings
from backend.services.stack_clients import PostgresTable, StackError

logger = logging.getLogger(__name__)


class GeneratedPipeline(BaseModel):
    yaml_text: str
    model_name: str
    generation_time_ms: int
    raw_text: str = ""          # the reply exactly as the model server sent it
    output_tokens: Optional[int] = None     # how long the reply was, if the server says


class ModelGenerator:
    """The fine-tuned 14B model that writes pipelines."""

    def __init__(self, settings: Settings):
        self._settings = settings

    def generate(self, question: str) -> GeneratedPipeline:
        """First attempt — the question on its own, as the model was trained."""
        return self._call(question)

    def correct(self, question: str, previous_reply: str, errors: List[str],
                tables: Dict[str, PostgresTable]) -> GeneratedPipeline:
        """Ask the model to fix its own last reply, which failed validation."""
        return self._call(build_correction_instruction(question, pipeline_in(previous_reply),
                                                       errors, tables))

    def server_model(self) -> Optional[str]:
        """What the server says it has loaded, or None when it cannot be reached."""
        try:
            url = f"{self._settings.model_server_url.rstrip('/')}/health"
            response = requests.get(url, timeout=3)
            return str(response.json().get("model") or "unknown") if response.ok else None
        except (requests.RequestException, ValueError):
            return None

    def model_name(self) -> Optional[str]:
        """The name shown on the screens. The stand-in is never shown as the real model."""
        loaded = self.server_model()
        return {"stand-in": "Stand-in for the fine-tuned model (no GPU)",
                "base": "Base model, not fine-tuned"}.get(
                    loaded, loaded and self._settings.model_name)

    def _send(self, instruction: str) -> Tuple[str, Optional[int]]:
        """(the model server's reply, untouched; its length in tokens)"""
        url = f"{self._settings.model_server_url.rstrip('/')}/generate"
        try:
            response = requests.post(
                url,
                json={"query": instruction,
                      "max_new_tokens": self._settings.model_max_new_tokens,
                      "temperature": self._settings.model_temperature},
                timeout=self._settings.model_timeout_seconds)
            response.raise_for_status()
            reply = response.json() or {}
        except requests.Timeout as error:
            raise StackError("model server", "it took too long") from error
        except requests.ConnectionError as error:
            raise StackError("model server", "it is not running") from error
        except (requests.RequestException, ValueError) as error:
            raise StackError("model server", _reason(error)) from error
        return str(reply.get("yaml") or ""), reply.get("output_tokens")

    def _call(self, instruction: str) -> GeneratedPipeline:
        started = time.monotonic()
        raw_text, output_tokens = self._send(instruction)
        yaml_text = to_current_names(pipeline_in(raw_text))
        if not yaml_text:
            raise StackError("model server", "it returned an empty reply")

        elapsed_ms = int((time.monotonic() - started) * 1000)
        logger.info("model generated %d characters in %d ms", len(yaml_text), elapsed_ms)
        return GeneratedPipeline(yaml_text=yaml_text, model_name=self.model_name() or "",
                                 generation_time_ms=elapsed_ms, raw_text=raw_text,
                                 output_tokens=output_tokens)


def _reason(error: Exception) -> str:
    """The server's own explanation when it gave one, else the error."""
    try:
        return str(error.response.json()["detail"])
    except (AttributeError, KeyError, TypeError, ValueError):
        return str(error)


def build_correction_instruction(question: str, previous_pipeline: str, errors: List[str],
                                 tables: Dict[str, PostgresTable]) -> str:
    """The retry prompt: the original question, what was wrong, and the real schema."""
    problems = "\n".join(f"- {error}" for error in errors)
    schema = "\n".join(table.describe() for table in tables.values()) or "(no tables resolved)"
    return (
        f"{question}\n\n"
        f"The pipeline below was generated for that request but failed validation.\n"
        f"Fix these problems and return the corrected pipeline YAML only.\n\n"
        f"Problems:\n{problems}\n\n"
        f"Available tables and columns:\n{schema}\n\n"
        f"Previous pipeline:\n{previous_pipeline}"
    )


# The model cannot be trained again, and it learned a few names this app does not use. Its
# reply is renamed as it arrives, so everything after this point sees one set of names.
_RENAMED = [
    (r"(?m)^([ \t]*(?:- )?type:[ \t]*)postgres_cdc\b", r"\g<1>postgres"),
    (r"(?m)^([ \t]*(?:- )?type:[ \t]*)snowflake\b", r"\g<1>results_table"),
    (r"(?m)^([ \t]*(?:- )?id:[ \t]*[\w-]*?)snowflake", r"\1results"),
    (r"\bSnowflake\b", "the results table"),
]
# Lines about how rows used to be transported and where results used to be stored.
_DROPPED = (r"(?m)^[ \t]*(?:\w+_topic:|capture_mode:|include_before_image:|"
            r"connection:[ \t]*megastore_snowflake|database:[ \t]*MEGASTORE_DW).*(?:\n|$)")


def to_current_names(yaml_text: str) -> str:
    """The model's pipeline, written with the names this app uses."""
    text = re.sub(_DROPPED, "", yaml_text)
    for old, new in _RENAMED:
        text = re.sub(old, new, text)
    return text.strip()


def pipeline_in(reply: str) -> str:
    """The pipeline YAML inside a model's reply, still in the model's own words."""
    return extract_yaml(strip_code_fence(reply.strip()))


def extract_yaml(text: str) -> str:
    """
    The pipeline inside a reply. A model can write words before or after it, so keep the
    `pipeline:` line and every indented or blank line under it.
    """
    lines = text.splitlines()
    start = next((i for i, line in enumerate(lines) if line.rstrip() == "pipeline:"), None)
    if start is None:
        return text                    # nothing to cut: the validator says what is wrong
    end = start + 1
    while end < len(lines) and (not lines[end].strip() or lines[end][0] in " \t"):
        end += 1
    return "\n".join(lines[start:end]).strip()


def strip_code_fence(text: str) -> str:
    """Remove a ```yaml fence if the model wrapped its answer in one."""
    if not text.startswith("```"):
        return text
    lines = text.splitlines()[1:]
    if lines and lines[-1].strip().startswith("```"):
        lines = lines[:-1]
    return "\n".join(lines).strip()
