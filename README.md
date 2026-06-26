# AskFlow

> **AI writes the data pipeline. A human approves it.**
> A business user asks a question in plain English, a fine-tuned 14B model writes the data
> pipeline, the server checks it, a data engineer approves it, and the live answer runs on
> Postgres. The example company is MegaStore, a retail chain.

**Watch it:** [docs/askflow_demo.mp4](docs/askflow_demo.mp4), about 3 minutes, with voice and captions.

## How it works

```
Business user asks a question
        ↓
Fine-tuned model writes a pipeline (YAML)
        ↓
Validator checks it ── wrong → the errors go back to the model (up to 3 times)
        ↓
Same as a running pipeline? ── yes → the business user gets that answer at once
        ↓ no
Slack tells the data engineer → they review it and approve it, or send it back with a reason
        ↓ approved
The pipeline goes live → Slack tells the business user it is approved
        ↓
The scheduler runs its query every 10 seconds → live answer on the screen, or Slack alerts
```

The same as pictures: [docs/diagrams](docs/diagrams/).

## Run it

You need Python 3, Node and Postgres (`brew install postgresql@16`). Once:

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && npm --prefix frontend install
```

Then everything starts with one command:

```bash
./stack.sh demo
```

Open http://localhost:5173. Choose **Business user** and click an example question, then choose
**Data engineer** and approve it. The Slack messages are printed in the terminal.

**The demo does not run the trained model.** That needs a GPU. A small stand-in
([model_server/stand_in.py](model_server/stand_in.py)) answers over the same HTTP contract with
pipelines written by hand, and only knows the example questions. Everything after the model is
the real thing: checks, review, deployment, scheduler, results and alerts. The screens say
"Stand-in" wherever the model is named.

### With the trained model

On the GPU machine:

```bash
python model_server/model_server.py
```

Here, with `MODEL_SERVER_URL` in `.env` set to that machine (copy `.env.example` to `.env`), run
each in its own terminal:

```bash
./stack.sh start && ./stack.sh app
```

```bash
npm --prefix frontend run dev
```

### With your Slack

Create an incoming webhook in Slack and put it in `.env` as `SLACK_WEBHOOK_URL`. New requests can
go to a channel of their own with `SLACK_WEBHOOK_ENGINEERS`. Without a webhook nothing is sent.

### With your own Postgres

Point the `POSTGRES_*` settings at it. Its user must be able to read the store tables and create
the `analytics` schema. Keep the database's time zone the same as the one its timestamps are
written in, and run one server per database (or set `SCHEDULER_ENABLED=false` on the others).

## What is in each folder

```
frontend/         The screens (React): src/business and src/engineer
backend/          The server (Python, Flask)
  api/              what the screens talk to
  agents/           one agent writes a pipeline, one deploys it (LangGraph)
  mcp_servers/      the tools the agents use
  pipeline/         the pipeline format, the checks, and turning it into Postgres SQL
  services/         scheduler, alerts, repeats, Slack messages, and calls to other servers
  core/             settings and the app's own database
model_server/     Serves the fine-tuned model on a GPU, and the stand-in for the demo
evaluation/       Measures the model (175 held-out questions, Pydantic validation, component accuracy)
schema/           The store's tables and sample data
postman/          The API requests, to try without the screens
stack.sh          Runs it all on one computer
training/, dataset/, unsloth_compiled_cache/     Fine-tuning. The app does not read these.
```

## The parts

**Agents.** The first reads the store's tables, asks the model, validates, and sends errors back
to the model. The second runs after approval: commit the YAML to GitHub (if set up), create the
results table, register the schedule, tell the business user on Slack.

**MCP servers.** The agents work through five small tool servers. The backend starts them itself.

| Server | Tools |
|---|---|
| postgres_schema | `list_postgres_tables`, `describe_postgres_tables` |
| scheduler | `register_pipeline`, `unregister_pipeline`, `get_pipeline_status` |
| results | `ensure_result_tables` |
| slack | `send_slack_message` |
| github | `commit_pipeline_yaml` |

**Validator.** Four checks: the YAML fits the pipeline format, its tables exist, its steps and
columns exist, and Postgres accepts the query it becomes.

**Review.** The engineer sees the question, what the pipeline does in plain words, sample result
rows, the YAML, the SQL, and the difference from a similar running pipeline. Time periods, numbers
and exclusions in the question are compared with the pipeline. Nothing goes live without approval.

**Repeated questions.** The same words get the running answer without asking the model. In other
words, the model writes a pipeline and the server compares what the two pipelines *do*: tables,
filters, grouping, period and calculations, not names. "Last 10 minutes" and "last 30 minutes"
share one pipeline that keeps one-minute totals. A narrower question (one region, a top 3) is
read from the running answer. When it is not certain, the engineer decides.

**Scheduler.** Runs each live pipeline's query every `POLL_INTERVAL_SECONDS` and writes only the
rows that changed, so running it twice changes nothing. An alert is sent once when a row starts
matching, and again only after it stopped and matches again. An alert on a *low* total waits for
the period to end. A pipeline that fails three times in a row is no longer shown as live.

## The model

| | |
|---|---|
| Base model | Qwen2.5-14B-Instruct |
| Method | QLoRA (4-bit), rank 16 |
| Adapter | 68,812,800 trained parameters (0.46%), 275 MB |
| Hardware | AMD Instinct MI300X, ROCm |
| Dataset | 8,917 question and pipeline pairs, 7,619 different questions |

### Results

| Model | Trained on | Result | What it measures |
|---|---|---|---|
| First run, June 2026 | 828 examples, 207 held out (1,035 in all), 500 steps (about 2.4 epochs) | **92%** (46 of 50 held-out questions) | Well-formed pipeline YAML: it loads and has a pipeline in it. **Not** exact match, **not** correctness |
| Full run | 6,981 examples, 300 validation, 175 held-out test (best checkpoint at step 3,750, val loss 0.0324) | **74.9%** exact match (131/175), **91.1%** components (1,219/1,338), **98.3%** valid pipeline format (172/175), **100%** valid YAML | Strict Pydantic schema parsing + component-level match on held-out questions (greedy decoding) |

The model learned an earlier version of the pipeline format. A few names have changed since, so
[model_generator.py](backend/services/model_generator.py) renames them as each reply arrives.

## Training

| | |
|---|---|
| Data | the three files in `dataset/`, one example per question |
| Split | 6,981 training, 300 validation, 207 test (kept out until the end) |
| Method | QLoRA (4-bit), rank 16, alpha 16. Each example ends with the end token; the loss counts only the YAML |
| Settings | learning rate 2e-4, batch 1 accumulated over 4 steps, 3 epochs, seed 42; validated and saved every 250 steps, best checkpoint kept |

**Run it** on the GPU machine: open [training/fine_tuning.ipynb](training/fine_tuning.ipynb), restart
the kernel and run every cell in order, once. Expect about 4 hours.

**Outputs when run:** running the notebook writes the adapter to `training/final_model_full/`,
losses to `training/results/training_log.json` and `loss.png`, evaluation replies to
`training/results/evaluation.json`, and package versions to `training/environment.txt`
(model weights and run artifacts are excluded from git; see `training/fine_tuning.ipynb` for the
saved run outputs).

## Known limits

- The trained model has not been run together with this version of the app, and neither has a
  real Slack workspace. Both were tested with stand-ins.
- Each run reads the source tables again. On 1 million orders, hourly totals took 0.3 s and
  one-minute totals 2 s. Much larger tables need an index on the time column, a longer interval,
  or another design.
- A change made and undone between two runs is never seen.
- An alert on a low total cannot fire for a period with no rows at all.
- Alerts go to Slack only. A pipeline that asks for email is flagged to the engineer.
- A results table keeps the newest 100,000 rows (`MAX_RESULT_ROWS`).
- The automatic comparison with the question can miss a dropped condition ("electronics"), so the
  engineer has to read the steps.
- The model only knows the MegaStore tables. Another database needs new training.
- There is no sign-in: anyone who can open the engineer's screen can approve.

## License

Apache License 2.0. See [LICENSE](LICENSE).
