# Lab 05 - DataOps and orchestration: Terraform, data quality, CI and Airflow

| Folder / file | What it is |
|---|---|
| `terraform/` | the data lake (one versioned, private S3 bucket) as code, with an S3 backend and the module `modules/data_lake` |
| `gx/` | the Great Expectations project: `products_suite` (`id` unique, `price` not null, `rating` 0-5), `products_checkpoint` |
| `sample/products.json`, `tests/` | 30 real products and the pytest tests (`3` data tests + `2` code tests) |
| `../.github/workflows/lab05.yml`, `requirements-ci.txt` | CI: GitHub Actions runs `pytest lab05/tests` at every push |
| `dags/carts_daily.py` | Part E: carts and their customers, daily, into `landing/` |
| `dags/lake_tasks.py`, `dags/quality_tasks.py`, `dags/lake_pipeline.py` | Parts F-G: bronze -> silver -> quality gate -> warehouse -> publish or notify |
| `start_airflow.sh` | starts `airflow standalone` with this lab's settings |

## Part H2 - done at home

1. **Monitoring.** `notify` writes the revenue change as the CloudWatch metric `AIE335/lab05 /
   revenue_change` (unit `Percent`, dimension `dag=lake_pipeline`). `is_publishable` passes the change
   to `notify` through XCom (key `revenue_change`). After G5, reading the metric back gave one data
   point: **8.0 %**. On AWS an alarm on this metric would notify someone instead of a log line.
2. **A better gate.** `publish` keeps every published day in `gold/history.json` (`{date: revenue}`).
   It has one entry per day, so running a day again replaces that entry and stays idempotent.
   `is_publishable` compares today's revenue with the **average of the last 7 published days**
   instead of only the last one, so one odd published day no longer sets the yardstick. In this
   lab there was only one published day (21.11), so the average was that day: 3,456,642.45.

## What the runs showed

- **B**: `Plan: 3 to add`, then `apply`. The state is at `s3://aie335-terraform-state/lab05/terraform.tfstate`.
  A second `plan` said *No changes*. `-var owner=someone-else` gave `1 to change` (a tag, in place).
  `-var project=aie336` gave *must be replaced* / `3 to add, 3 to destroy`. `destroy` removed 3 resources.
- **C**: 194 products in 24 categories, **24 of 24** batches passed. The bad batch failed all three
  expectations (`[1, 1]`, `[nan]`, `[7.5]`).
- **D**: `3 passed` locally. The GitHub check has **not run yet**: nothing has been pushed.
- **E**: with the planted `/shopping_carts`, all 8 catch-up runs failed at `get_carts`
  (`AssertionError: Not Found`, after 3 retries). After the fix and a clear, 8 green runs and 16
  files in `landing/`.
- **F**: valid records: carts 798 (of 800 lines: `drop_duplicates` removed 2 identical lines),
  products 194, users 208. `5 passed`.
- **G3**: first run "no published day yet" -> publish. Second run "change 0.0%" -> publish. Revenue
  after discount 3,456,642.45.
- **G4**: a rating of 7.5 -> `data_quality` failed (`ValueError: … fails the suite`). Everything after
  it was *upstream failed* and nothing was published. Re-extracting repaired the run.
- **G5**: euros -> `data_quality` passed, revenue 3,180,110.94, change **8.0%** > 5% -> `notify`, and
  `publish` was skipped. Re-extracting brought the revenue back and published it again.

## Answers

**1. What does `terraform plan` compare? Why *No changes*, and why would a new `project` destroy the
bucket?** It compares three things: the **configuration** (what I declared), the **state** (what
Terraform built and recorded) and the **real platform** (refreshed through the provider). The
second plan found all three equal, so there was nothing to do. The configuration describes an end
state, not steps, so running it again is safe. `project` is part of the bucket's **name**, and S3
cannot rename a bucket. The name is a "forces replacement" attribute, so Terraform must destroy the
old bucket (with `force_destroy`, every file in it) and create a new one. The plan said *must be
replaced*. A new `owner` only changes a tag, which is an in-place update (`~`).

**2. Where is Terraform's state, and why is it not in git?** In the S3 backend:
`s3://aie335-terraform-state/lab05/terraform.tfstate`, with a lock file next to it (`use_lockfile`),
so only one `apply` runs at a time. It is not in git because it can contain secrets (resource
attributes, sometimes passwords in plain text). It changes at every apply, and two people with two
copies in git would overwrite each other's record of reality. The remote backend gives one shared
copy plus locking. `.gitignore` also excludes `*.tfstate` and `terraform/.terraform/`.

**3. What is a batch in Part C, and in my term project?** A **batch** is one slice of the data that
GX validates on its own. In Part C it is the products of **one category** (24 batches, one
checkpoint run each). The batch definition takes "the whole DataFrame" that each run hands over.
In a term project that ingests data daily, the natural batch is **one day's partition** (for
example `silver/YYYY/MM/DD/`), as `data_quality` already does in Part G. For a multi-source
project it could also be one source per day.

**4. Which failure did GX catch in Part G, which not, and what caught the second?** GX caught the
**loud** failure (G4): a rating of 7.5 breaks the rule "rating between 0 and 5", so `data_quality`
failed and nothing downstream ran. GX did **not** catch the **silent** failure (G5): amounts in
euros are still valid numbers, not missing, not out of any range in the suite. It was caught by the
**reconciliation** in `is_publishable`: revenue 3,180,110.94 against a baseline of 3,456,642.45 is
an 8.0 % change, above the 5 % tolerance, so the branch went to `notify` and nothing was published.
Rules about single values cannot see a change that is plausible row by row. Comparing aggregates
over time can.

**5. Why do file names carry the logical date? What did `catchup=True` do in Part E?** The logical
date says **which day's data** a run is about, not when it happened to run. Putting it in the key
(`landing/carts/2026-11-05/…`, `gold/2026/11/21/…`) makes each run write its own partition.
Re-running a day (a retry, a clear, a backfill) **replaces** that day's files instead of adding
duplicates: idempotence, as G3 showed, where both runs wrote the same files. `catchup=True` made
Airflow create a run for every missed interval between `start_date` (05.11) and `end_date` (12.11)
as soon as the DAG was unpaused: **8 runs**, one after the other because of `max_active_runs=1`.

**6. Variables, templates, XCom: one sentence each.**
- **Variables** are settings stored in Airflow rather than in code: the bucket name is the variable
  `data_lake_bucket`, so another environment only changes the variable, not the DAG.
- **Templates** are filled in when a task runs, not when the file is parsed:
  `"{{ var.value.data_lake_bucket }}"` and `PARTITION = '{{ macros.ds_format(ds, …) }}'` became
  `aie335-123456789012-data-lake` and `2026/11/21` for each run.
- **XCom** passes small values between tasks: `transform_<source>` pushes `valid_records` and
  `notification` pulls them. `build_warehouse` (TaskFlow) returns the revenue, which
  `is_publishable` and `publish` pull.

**7. Why does `end` need `none_failed_min_one_success`?** After the branch, one of `publish` and
`notify` is always **skipped**. The default trigger rule `all_success` would then skip `end` too,
and the run would never reach a clean end. `none_failed_min_one_success` runs `end` when no
upstream task failed and at least one succeeded: exactly one branch ran. If something upstream
**failed** (G4), `end` does not run, so the run stays visibly failed.

## Notes

- In this run the browser (UI) steps were done with the equivalent Airflow CLI commands:
  `dags unpause`, `dags trigger -l <now>`, `tasks clear -t … -d` (with `-s/-e` for the latest run),
  and `variables set`. The DAGs, tasks and results are the same.
- The notebook writes `../.github/workflows/lab05.yml` at the top of the repository, as D3 asks.
