"""
The Slack messages people get while a request moves through review.

    a new pipeline waits for review     -> the data engineers
    approved, sent back                 -> the business user who asked

A notice never stops the flow: if Slack is not set up or is down, that is logged and the
request carries on. Alerts from running pipelines are in services/alerts.py.
"""
import logging
from typing import List

from backend.core.config import get_settings
from backend.services.stack_clients import slack

logger = logging.getLogger(__name__)
_WEB_URL = get_settings().web_url.rstrip("/")


def review_needed(question: str, asked_by: str, pipeline_name: str) -> str:
    return (f"New request to review from {asked_by}: \"{question}\"\n"
            f"The AI wrote the pipeline {pipeline_name} and it passed the checks. "
            f"Review it: {_WEB_URL}/engineer")


def approved(question: str, asked_by: List[str], approved_by: str, request_id: str) -> str:
    return (f"{' and '.join(asked_by)}, your request is approved and live: \"{question}\"\n"
            f"Approved by {approved_by}. See the answer: {_WEB_URL}/business/{request_id}")


def sent_back(question: str, asked_by: List[str], sent_back_by: str, reason: str) -> str:
    return (f"{' and '.join(asked_by)}, {sent_back_by} sent your request back: "
            f"\"{question}\"\nReason: {reason}")


def send(audience: str, message: str) -> None:
    """Post to "business" or "engineers"; a problem is logged, never raised."""
    try:
        if not slack.tell(audience, message):
            logger.warning("no Slack message to %s: set SLACK_WEBHOOK_URL in .env", audience)
    except Exception as error:
        logger.warning("could not send the Slack message to %s: %s", audience, error)
