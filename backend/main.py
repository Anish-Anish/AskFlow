"""
AskFlow API.

    flask --app backend.main run --port 8000 --reload

Every route lives under /api/v1 and returns plain JSON, which the React screens in
frontend/ read.
"""
import json
import logging
import sys
import threading

from flask import Flask, jsonify, request
from flask_cors import CORS
from pydantic import ValidationError
from werkzeug.exceptions import HTTPException
from werkzeug.serving import is_running_from_reloader

from backend.core.config import get_settings
from backend.core.database import initialise_database, recover_interrupted_requests
from backend.api.routes import business, engineer, monitor
from backend.services.scheduler import scheduler
from backend.services.stack_clients import StackError

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s | %(levelname)-7s | %(name)-38s | %(message)s")
logger = logging.getLogger(__name__)

settings = get_settings()

app = Flask(__name__)
app.config["TITLE"] = "AskFlow API"
app.config["VERSION"] = "1.0.0"

CORS(app, origins=settings.cors_origins, supports_credentials=True)

app.register_blueprint(business.router)
app.register_blueprint(engineer.router)
app.register_blueprint(monitor.router)

_initialised = False
_init_lock = threading.Lock()


@app.before_request
def _ensure_initialised() -> None:
    """Prepare the app's own database before the first request is answered."""
    global _initialised
    if _initialised:
        return
    with _init_lock:
        if _initialised:
            return
        initialise_database()
        recover_interrupted_requests()
        logger.info("AskFlow API ready — model server: %s", settings.model_server_url)
        _initialised = True


def _start_scheduler() -> None:
    """
    Run live pipelines from the moment the server starts, not from its first request. With
    auto-reload on, the watching parent process must not run them: it keeps the old code.
    """
    reloading = ("--no-reload" not in sys.argv and
                 ("--reload" in sys.argv or "--debug" in sys.argv or __name__ == "__main__"))
    if settings.scheduler_enabled and (is_running_from_reloader() or not reloading):
        scheduler.start()


_start_scheduler()


@app.errorhandler(StackError)
def handle_stack_error(error: StackError):
    """A server in the stack failed — say which one, with a 502."""
    logger.error("%s failed on %s: %s", error.service, request.path, error.message)
    return jsonify({"error": f"{error.service} is not responding",
                    "detail": error.message}), 502


@app.errorhandler(ValidationError)
def handle_validation_error(error: ValidationError):
    """Request body failed Pydantic validation — return 422 with details."""
    return jsonify({"detail": json.loads(error.json())}), 422


@app.errorhandler(HTTPException)
def handle_http_exception(error: HTTPException):
    """Return JSON errors matching the API's {'detail': ...} contract."""
    return jsonify({"detail": error.description}), error.code


@app.get("/health")
def health():
    """Liveness probe for the API process itself."""
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    _ensure_initialised()
    app.run(host="0.0.0.0", port=8000, debug=True)
