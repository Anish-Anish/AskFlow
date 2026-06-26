"""
Sends the Slack alerts of alert pipelines.

On every poll the scheduler hands over the rows an alert sink's query returns now. A
message goes out for a row only when it starts matching: rows already alerted are kept in
the SentAlert table. A row that stops matching is forgotten, so it alerts again if it
matches once more later.

Only Slack is sent. Other alert types are flagged to the engineer at review.
"""
import logging
import os
import re
import time
from typing import Any, Callable, Dict, Optional

from dotenv import dotenv_values

from backend.core.config import Settings
from backend.core.database import SentAlert, session_scope
from backend.pipeline.spec import SlackSink

logger = logging.getLogger(__name__)
_PLACEHOLDER = re.compile(r"\$\{\s*(\w+)\s*\}")
_TEAM_WEBHOOK = re.compile(r"\$\{\s*(?:env\.)?(SLACK_WEBHOOK\w*)\s*\}")


def fill(template: str, row: Dict[str, Any]) -> str:
    """Put the row's values into ${column}. Anything else is left as written."""
    return _PLACEHOLDER.sub(lambda m: str(row.get(m[1], row.get(m[1].lower(), m[0]))), template)


def webhook_for(sink: SlackSink, settings: Settings) -> Optional[str]:
    """
    Where to post: the team webhook the pipeline names, else SLACK_WEBHOOK_URL.

    The pipeline text comes from the AI, so only your own SLACK_WEBHOOK_... settings or a
    real Slack webhook address are ever used.
    """
    wanted = (sink.webhook_url or "").strip()
    team = _TEAM_WEBHOOK.fullmatch(wanted)
    if team:
        # values in .env are not in the environment, so read the file too
        found = os.environ.get(team[1]) or dotenv_values(".env").get(team[1])
        return found or settings.slack_webhook_url or None
    if wanted.startswith("https://hooks.slack.com/"):
        return wanted
    return settings.slack_webhook_url or None


def act_on_new_rows(topic: str, rows: Dict[str, Any], act: Callable[[Any], bool],
                    limit: Optional[int] = None) -> int:
    """
    Call `act` once for every row of `rows` ({row key: row}) that was not there the last
    time, and forget the ones that are gone. A row is remembered only when `act` returns
    True, so a failed one is tried again on the next poll. Returns how many were done.
    """
    with session_scope() as session:
        done = {key for (key,) in session.query(SentAlert.row_key).filter(SentAlert.topic == topic)}
        gone = list(done - rows.keys())
        for start in range(0, len(gone), 500):
            (session.query(SentAlert)
             .filter(SentAlert.topic == topic, SentAlert.row_key.in_(gone[start:start + 500]))
             .delete(synchronize_session=False))

    count = 0
    for key, row in rows.items():
        if key in done:
            continue
        if limit is not None and count >= limit:
            logger.warning("%s: more new rows than %d, the rest follow on the next poll",
                           topic, limit)
            break
        if not act(row):
            break                       # not set up or refused: try them again later
        with session_scope() as session:            # one at a time: a crash loses at most one
            session.merge(SentAlert(topic=topic, row_key=key))
        count += 1
    return count


class AlertSender:
    def __init__(self, settings: Settings, slack):
        self._settings = settings
        self._slack = slack

    def evaluate(self, topic: str, sink: SlackSink, rows: Dict[str, dict], pipeline: str) -> int:
        """Send a message for every newly matching row. Returns how many were sent."""
        if not self._settings.alerts_enabled:
            return 0
        sent = []

        def send(row: dict) -> bool:
            if sent:
                time.sleep(1)                       # Slack accepts about one a second
            if not self.deliver(sink, row, pipeline):
                return False
            sent.append(row)
            return True

        return act_on_new_rows(topic, rows, send, self._settings.max_alerts_per_poll)

    def deliver(self, sink: SlackSink, row: dict, pipeline: str) -> bool:
        message = fill(sink.message_template, row) if sink.message_template else (
            f"{pipeline.replace('_', ' ')}: "
            + ", ".join(f"{name}={value}" for name, value in row.items()))
        url = webhook_for(sink, self._settings)
        if url:
            return self._slack.post_to_webhook(url, message)
        logger.warning("alert not sent: set SLACK_WEBHOOK_URL in .env")
        return False
