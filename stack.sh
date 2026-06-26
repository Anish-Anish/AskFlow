#!/usr/bin/env bash
# Runs the project on this computer, without Docker or a GPU.
#
#   ./stack.sh demo      everything at once: open http://localhost:5173, Ctrl-C ends it
#
# or one part at a time, each in its own terminal:
#
#   ./stack.sh start     its own Postgres, port 5433 (the first time with sample data)
#   ./stack.sh model     the stand-in for the fine-tuned model, port 9000
#   ./stack.sh app       the backend, port 8000
#   ./stack.sh traffic   make a new sale every few seconds, so live answers move
#   ./stack.sh eval      score the model: benchmark, compare, run, selftest, report ...
#   ./stack.sh status    show whether Postgres is running
#   ./stack.sh stop      stop Postgres
#   ./stack.sh reset     stop, then delete the data and start clean next time
#
# Needs PostgreSQL 15 or newer:  brew install postgresql@16
# Everything it creates is in the hidden folder .stack/.
# How often pipelines run:  POLL_INTERVAL_SECONDS=5 ./stack.sh app   (default 10)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
STACK="$ROOT/.stack"
DATA="$STACK/data"
LOGS="$STACK/logs"
PYTHON="$ROOT/.venv/bin/python"
PG_PORT=5433
export LC_ALL="${LC_ALL:-en_US.UTF-8}" PGPASSWORD=megastore

fail() { echo "$*" >&2; exit 1; }

find_tools() {
  PG_BIN=""
  for dir in /opt/homebrew/opt/postgresql@{17,16,15}/bin /usr/local/opt/postgresql@{17,16,15}/bin; do
    [ -x "$dir/pg_ctl" ] && PG_BIN="$dir" && break
  done
  [ -n "$PG_BIN" ] || PG_BIN="$(dirname "$(command -v pg_ctl || echo /missing/pg_ctl)")"
  [ -x "$PG_BIN/pg_ctl" ] || fail "PostgreSQL was not found: brew install postgresql@16"
}

psql_stack() { "$PG_BIN/psql" -h localhost -p "$PG_PORT" -U megastore -v ON_ERROR_STOP=1 -q "$@"; }

start_postgres() {
  mkdir -p "$DATA" "$LOGS"
  local data="$DATA/postgres" first=""
  if [ ! -f "$data/PG_VERSION" ]; then
    first=yes
    printf 'megastore' > "$DATA/password"
    "$PG_BIN/initdb" -D "$data" -U megastore --pwfile="$DATA/password" --auth=scram-sha-256 -E UTF8 --locale=C >/dev/null
    rm "$DATA/password"
    printf "port = %s\nlisten_addresses = 'localhost'\nunix_socket_directories = ''\n" \
      "$PG_PORT" >> "$data/postgresql.conf"
  fi
  "$PG_BIN/pg_ctl" -D "$data" status >/dev/null 2>&1 ||
    "$PG_BIN/pg_ctl" -D "$data" -l "$LOGS/postgres.log" -w start >/dev/null
  if [ -n "$first" ]; then
    psql_stack -d postgres -c "CREATE DATABASE megastore_retail"
    psql_stack -d megastore_retail -f "$ROOT/schema/megastore_complete_schema.sql"
    psql_stack -d megastore_retail -f "$ROOT/schema/sample_data.sql"
    echo "loaded the store tables and sample data"
  fi
  echo "Postgres      localhost:$PG_PORT"
}

stop_postgres() {
  find_tools
  if "$PG_BIN/pg_ctl" -D "$DATA/postgres" status >/dev/null 2>&1; then
    "$PG_BIN/pg_ctl" -D "$DATA/postgres" -w stop >/dev/null
    echo "stopped postgres"
  fi
}

# what the backend needs to know to use this stack; your .env still applies
app_settings() {
  export POSTGRES_HOST=localhost POSTGRES_PORT="$PG_PORT" POSTGRES_DB=megastore_retail \
    POSTGRES_USER=megastore POSTGRES_PASSWORD=megastore LATE_DATA_SECONDS=10 \
    STUDIO_DB_URL="sqlite:///$DATA/studio.db" PYTHONDONTWRITEBYTECODE=1
}

run_app() { exec "$PYTHON" -m flask --app backend.main run --port 8000; }

new_sales() {
  while true; do
    psql_stack -d megastore_retail <<'SQL'
WITH sale AS (
  INSERT INTO orders (order_number, customer_id, store_id, order_status, channel, subtotal,
                      total_amount, order_date, created_at, updated_at)
  SELECT 'LIVE-' || to_char(clock_timestamp(), 'YYMMDDHH24MISSMS'), c, s, 'CONFIRMED',
         CASE WHEN s = 7 OR c % 4 = 0 THEN 'ONLINE' ELSE 'IN_STORE' END, a, a,
         LOCALTIMESTAMP, LOCALTIMESTAMP, LOCALTIMESTAMP
  FROM (SELECT 1 + floor(random() * 20)::int AS c, 1 + floor(random() * 7)::int AS s,
               500 + floor(random() * 4000) AS a) AS pick
  RETURNING order_id, total_amount
), paid AS (
  INSERT INTO payments (order_id, payment_method, payment_status, amount)
  SELECT order_id, 'UPI', 'SUCCESS', total_amount FROM sale
)
INSERT INTO order_items (order_id, product_id, product_sku, product_name, unit_price, quantity)
SELECT s.order_id, p.product_id, p.product_sku, p.product_name, p.base_price, 1
FROM sale s JOIN products p ON p.product_id = 1 + s.order_id % 12;
UPDATE inventory SET quantity_on_hand = GREATEST(quantity_allocated, quantity_on_hand - 1),
                     last_updated = LOCALTIMESTAMP
WHERE inventory_id = 1 + floor(random() * 60)::int;
SQL
    sleep 3
  done
}

demo() {
  [ -x frontend/node_modules/.bin/vite ] || fail "Run this first: npm --prefix frontend install"
  trap 'trap - EXIT; kill $(jobs -p) 2>/dev/null; wait' EXIT
  trap 'exit 0' INT TERM
  "$PYTHON" model_server/stand_in.py 2>/dev/null &
  export MODEL_SERVER_URL=http://127.0.0.1:9000
  # Slack messages are printed here, unless you have set your own Slack webhook
  if [ -z "${SLACK_WEBHOOK_URL:-}" ] && ! grep -qs '^SLACK_WEBHOOK_URL=.' .env; then
    export SLACK_WEBHOOK_URL=$MODEL_SERVER_URL/slack/business
    export SLACK_WEBHOOK_ENGINEERS=$MODEL_SERVER_URL/slack/data-engineers
  fi
  run_app >"$LOGS/app.log" 2>&1 &
  (cd frontend && exec node_modules/.bin/vite) >"$LOGS/screens.log" 2>&1 &
  new_sales &
  echo "Open http://localhost:5173    (Ctrl-C ends it; logs are in .stack/logs)"
  wait
}

cd "$ROOT"
case "${1:-}" in
  demo) find_tools; start_postgres; app_settings; demo ;;
  start) find_tools; start_postgres ;;
  model) exec "$PYTHON" model_server/stand_in.py ;;
  app) app_settings; run_app ;;
  traffic)
    find_tools
    echo "A new sale every 3 seconds. Press Ctrl-C to stop."
    new_sales
    ;;
  eval)
    find_tools; start_postgres >&2
    app_settings
    exec "$PYTHON" -m evaluation "${@:2}"
    ;;
  status)
    find_tools
    "$PG_BIN/pg_ctl" -D "$DATA/postgres" status >/dev/null 2>&1 && echo "Postgres  up" || echo "Postgres  down"
    ;;
  stop) stop_postgres ;;
  reset)
    stop_postgres
    rm -rf "$DATA" "$LOGS"
    echo "deleted the data"
    ;;
  *) sed -n '2,/^set /p' "$0" | sed '$d'; exit 1 ;;
esac
