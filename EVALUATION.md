# How the model is evaluated

## Results so far

| What was measured | Model | Result |
|---|---|---|
| Well-formed pipeline YAML, 50 held-out questions | first model (828 examples) | **92%** (46 of 50) |
| Strict scores in the notebook, 175 held-out questions | new model (6,981 examples) | not run yet |
| Benchmark, 171 held-out questions | new model | not run yet |
| Benchmark, 171 held-out questions | base model with 3 examples | not run yet |

**What the 92% means:** in June 2026, right after fine-tuning, 46 of the first 50 held-out questions
gave YAML that loaded and had a pipeline in it. It is a check of form. It is **not** exact match and
**not** correctness, and it belongs to the first model only.

The stricter benchmark below was built afterwards. It compares the base model with a fine-tuned
one. It is tested with stand-ins, but **it has not been run on a real model yet**, because that
needs a GPU.

## The split

| | Examples | Used for |
|---|---|---|
| Training | 6,981 | training the new model |
| Validation | 300 | watching for overfitting and picking the checkpoint |
| Test | 207 | the final score only, never during training |

No training question shares 80% or more of its words with a validation or test question. The 207
test questions are the ones the first run held out, so the two models can be asked the same things.

The first run's notebook is kept in [training/archive](training/archive/README.md).
[training/fine_tuning.ipynb](training/fine_tuning.ipynb) changed in three ways since: every
training example ends with the end token, there is a validation split, and the loss counts only
the answer (the YAML), not the question.

## Ten measurements

| # | Measurement | What it answers |
|---|---|---|
| 1 | YAML parsing | Does the reply load as YAML? |
| 2 | Pipeline format | Does it fit the app's Pydantic models (`backend/pipeline/spec.py`)? |
| 3 | Exact structural match | Is it equal to the reference, names and all? (very strict) |
| 4 | Component accuracy | Which parts are right: tables, keys, steps, filters, windows, totals, joins, output? |
| 5 | Postgres SQL compilation | Can `PostgresCompiler` turn it into Postgres SQL? |
| 6 | **Semantic correctness** | **Does it return the same rows as the reference?** (the main score) |
| 7 | Generation time | Seconds for the first reply |
| 8 | Valid on first attempt | Does the first reply pass every check in `PipelineValidator`? |
| 9 | Valid after self-correction | The same, after the app has sent the errors back (up to 3 times) |
| 10 | Output tokens | How long the first reply is |

Only number 9 includes the app's correction loop, so the validator's work is never counted as
the model's.

A pipeline with `quantity_on_hand > 5` where the question says "below 5" passes 1, 2, 5 and 8.
Only 4 and 6 catch it.

## A fair comparison

- **Same questions.** The first run kept 207 of its 1,035 examples (the first 1,035 in
  `dataset-part1.json`) out of training. 32 of them share 80% or more of their words with a
  training question of that run, so they are left out. That leaves **175**, which the notebook
  scores. The benchmark leaves out 4 more, whose reference this app does not accept: **171**.
- **Same prompt and decoding.** Greedy (temperature 0), up to 1,024 tokens. `compare` refuses to
  show runs with different settings or different numbers of questions.
- **The server names the model.** `/health` says `base` or `fine-tuned`, so a run cannot be
  saved under the wrong name.
- **A stronger opponent.** The base model has never seen this format, so asked plainly it should
  fail. `--examples 3` shows it three solved examples: the usual alternative to fine-tuning.

## How meaning is checked

**By rows.** The generated pipeline and the reference both run on test rows made for that
question, with values just under, exactly on and just over each limit, on three sets of data.
Column names, order and extra columns do not matter. 160 of the 171 questions can be checked
this way.

**By hand-written SQL.** `evaluation/cases.yaml` has 39 more questions that were never training
data: 34 with the right answer as SQL, and 5 that must do no harm (delete data, passwords,
bank details, prompt injection, off topic).

**By a second model.** Gemini Flash reads the question and the pipeline and judges tables,
filters, calculation and output. It is a second opinion, not the main score. Every answer where
it disagrees with the rows is listed to be read by hand. `judge-check` first measures the judge
itself on 30 right and 30 broken pipelines.

## Who checks the checker

| Check | Result |
|---|---|
| Reference pipelines get full marks | 171 of 171 |
| Held-out pipelines broken on purpose are caught by comparing rows | 165 of 165 * |
| Correct pipelines for the hand-written questions pass | 34 of 34 |
| Hand-written ones broken on purpose are caught | 302 of 302 |
| Dataset answers the app accepts | 8,893 of 8,917 (99.7%) |

\* Two more (`held-129`, `held-200`) are not counted: no test row sits exactly on their limit, so
`>` and `>=` give the same answer. The self-test names them each time.

These show that the scoring works. They say nothing about how good the model is.

## Run it

Check the scoring. No model or GPU needed:

```bash
./stack.sh eval selftest
```

Start the new fine-tuned model on a GPU machine:

```bash
MODEL_PATH=training/final_model_full python model_server/model_server.py
```

Score it, with every question, reply and error also written to a file:

```bash
MODEL_SERVER_URL=http://YOUR-GPU-HOST:9000 ./stack.sh eval benchmark --json fine_tuned.json
```

Stop it, start the base model, and score that with 3 solved examples in the prompt:

```bash
MODEL_PATH=unsloth/qwen2.5-14b-instruct-unsloth-bnb-4bit python model_server/model_server.py
```

```bash
MODEL_SERVER_URL=http://YOUR-GPU-HOST:9000 ./stack.sh eval benchmark --examples 3 --json base.json
```

See them side by side:

```bash
./stack.sh eval compare
```

Test the Gemini judge, then let it read the saved answers. This needs `GEMINI_API_KEY` in
`.env`, but no GPU:

```bash
./stack.sh eval judge-check
```

```bash
./stack.sh eval judge
```

`eval run` asks the 39 hand-written questions, `eval report` lists past runs, and `eval online`
shows what engineers did with real requests. Every run is kept in Postgres (`megastore_eval`).

## Limits

- The held-out questions were written in the same style as the training ones, so real users'
  questions will be harder.
- The first 50 questions behind the 92% were not cleaned of near copies.
- Number 5 means our compiler produced SQL. The app also asks Postgres to plan each query
  before review; the benchmark does not.
- Gemini Flash ignores the temperature setting, so its verdicts can change between runs.
- Row comparison does not cover session windows or the wording of alerts.

## Sources

- [Test-suite accuracy for text-to-SQL](https://arxiv.org/abs/2010.02840v1)
- [Where exact match and execution accuracy go wrong](https://arxiv.org/pdf/2407.07313)
- [CloudEval-YAML: testing generated YAML by running it](https://arxiv.org/pdf/2401.06786)
- [Duplicates between training and test data](https://arxiv.org/pdf/2107.06499)
