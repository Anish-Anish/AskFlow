"""Settings are read once, so the test database is chosen before any test file imports the app."""
import os
import tempfile

os.environ.setdefault("STUDIO_DB_URL", f"sqlite:///{tempfile.mktemp(suffix='.db')}")
os.environ.setdefault("ALERTS_ENABLED", "false")        # tests never post to Slack
os.environ.setdefault("SCHEDULER_ENABLED", "false")     # tests run pipelines themselves
