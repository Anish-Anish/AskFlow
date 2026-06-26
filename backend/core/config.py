"""
All settings in one place. Every value can be overridden with an environment
variable of the same name (see .env.example).
"""
from functools import lru_cache
from typing import List

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # ── Postgres: the store database the pipelines read ──────────────────────
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "megastore_retail"
    postgres_user: str = "megastore"
    postgres_password: str = "megastore"
    postgres_schema: str = "public"

    # ── The studio's own database (pipeline requests, approvals, deployments) ─
    studio_db_url: str = "postgresql+psycopg2://megastore:megastore@localhost:5432/megastore_studio"

    # ── Scheduler: runs every live pipeline's query on an interval ───────────
    scheduler_enabled: bool = True
    poll_interval_seconds: float = Field(default=10, ge=1)
    late_data_seconds: int = 30         # how long after a time period ends to still wait for rows
    query_timeout_seconds: float = 30   # one pipeline query may run this long
    max_result_rows: int = 100_000      # a results table keeps the newest this many rows

    # ── Results: where pipeline output lands and answers are read from ───────
    # A schema in the Postgres database above, apart from the shop tables.
    results_schema: str = "analytics"

    # ── Slack: incoming webhooks. Without one, nothing is sent. ──────────────
    slack_webhook_url: str = ""         # business users: "approved" messages and alerts
    slack_webhook_engineers: str = ""   # data engineers: new requests (empty: same as above)
    alerts_enabled: bool = True         # post alert pipelines' new matches to Slack
    max_alerts_per_poll: int = 20       # the rest follow on the next poll

    # ── GitHub: approved pipeline YAML is committed here ─────────────────────
    github_token: str = ""
    github_owner: str = "megastore"
    github_repo: str = "megastore-pipelines"
    github_branch: str = "main"

    # ── The fine-tuned model server (model_server/model_server.py) ───────────
    model_server_url: str = "http://localhost:9000"
    model_max_new_tokens: int = 1024    # the longest training answers need about 900
    model_temperature: float = 0.0      # 0 = greedy: the same question gives the same YAML
    model_timeout_seconds: float = 300.0
    model_name: str = "Qwen2.5-14B (MegaStore-LoRA)"

    # ── Gemini: a second opinion in the evaluation only, never in the app ─────
    gemini_api_key: str = ""
    gemini_model: str = "gemini-3.8-flash"

    # ── Agent behaviour ──────────────────────────────────────────────────────
    max_correction_attempts: int = 3

    # ── API ──────────────────────────────────────────────────────────────────
    web_url: str = "http://localhost:5173"      # the screens, for links in Slack messages
    # Web addresses allowed to call /api/v1 (the React app runs on 5173).
    cors_origins: List[str] = ["http://localhost:5173", "http://localhost:3000"]
    http_timeout_seconds: float = 20.0

    @property
    def postgres_url(self) -> str:
        return (f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
                f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}")


@lru_cache
def get_settings() -> Settings:
    return Settings()
