# First run, June 2026
- [first_run_june_2026.ipynb](first_run_june_2026.ipynb): the first training run, on 828 examples, kept as a record.
- Edited after the run: two cells that have output were commented out later.
- Its note "92 percent accuracy on 500 QA pairs" is wrong: it was 46 of 50 held-out questions gave well-formed YAML.
- The training log stops at step 501 of 621, and the saved model is from step 500.
- It reads an old dataset path, so it cannot be re-run. Train with [../fine_tuning.ipynb](../fine_tuning.ipynb).
