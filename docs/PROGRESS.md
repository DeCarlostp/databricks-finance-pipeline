# Progress log

Newest entry at the top. Every PR adds one.

## 23/12/2026 · P1-E: weekly job and image metadata check

- Added `databricks.yml`, a Databricks Asset Bundle with one job,
  `finpipe weekly`: four notebook tasks, 01_bronze -> 02_silver -> 03_gold
  -> 04_governance, each depending on the one before. Serverless, one
  concurrent run, one retry per task after 5 minutes, 30 minute task
  timeout, 2 hour job timeout, failure email to the user who deploys it.
  Runs Sundays at 16:00 Australia/Brisbane. The `catalog` job parameter
  reaches each notebook's widget.
- The bundle names no host, token or email. The README's new "How it runs"
  section gives both ways to create the job: `databricks bundle deploy`
  after `databricks auth login` in the browser, or the Jobs UI.
- `tests/test_job.py` (9 tests): the tasks form one chain in the run order
  that the notebook headers and the README state, every task points at a
  notebook in `notebooks/`, no task sets a cluster, and the retry, timeout,
  schedule, concurrency, email and parameter settings. It also fails if a
  host, token or email address appears in `databricks.yml`.
- `scripts/image_metadata.py`: `--check` fails if a PNG in `docs/images`
  has EXIF, XMP, text, a timestamp or any chunk outside a short list of
  pixel and colour chunks, if it's palette or greyscale, or if a file isn't
  a PNG. `--strip` drops those chunks without re-encoding. CI runs
  `--check`. 13 tests, including one that the pixel data is unchanged
  after stripping. The eight screenshots pass as they are.
- PyYAML added as a dev dependency, to read `databricks.yml` in the tests.
- **The job was created in the Jobs UI, not deployed from the bundle.**
  The Databricks CLI install was flagged as untrusted, so it wasn't
  installed. Settings in the UI: source Git provider (this repo, branch
  `main`) with paths without `.py`, Notebook Environment on every task, 1
  retry after 5 minutes, serverless auto-optimization off, and the schedule
  moved to Sundays at 16:00 Brisbane time, so a failure email arrives when
  I can act on it.
- `databricks.yml`, the README's "How it runs" and DECISIONS now match the
  UI job: `git_source` on `main`, `source: GIT` with paths like
  `notebooks/01_bronze`, `disable_auto_optimization: true`, and the cron
  `0 0 16 ? * SUN`. The file says it isn't deployed, and the README's
  bundle deploy steps are gone. DECISIONS has two new sections: why the job
  runs from GitHub, and why it was made in the UI.
- `tests/test_job.py` now also checks the Git source, the paths,
  auto-optimization and the 5 minute retry wait. `uv run pytest`: 247
  passed.
- Schedule corrected to Sundays at 16:00 Australia/Brisbane
  (`0 0 16 ? * SUN`) in `databricks.yml`, the README, the schedule test and
  DECISIONS: a failure email at 16:00 arrives when I can act on it.
- `docs/DECISIONS.md` is now the interview study guide. Every entry has five
  parts (Decision, Why, Alternatives considered, What would change at scale,
  In an interview), and an index at the top lists every entry with a
  one-line summary. The older entries gained the missing parts; their
  decisions and facts are unchanged. CLAUDE.md rule 13 makes the format
  required for every entry.
- New DECISIONS entry, "Photon fallback in silver's window checks": on the
  job's first run (23/12/2026) Databricks flagged silver's write with
  "Rewrite the query to use photon-supported expressions for Window". 8,579
  rows read, 8,191 written, 9.1 s wall-clock, 2.55 s task time, 54% of it in
  Photon. Left as is at this size; the entry names the three window
  expressions in the code and what I'd do at millions of rows.
- First run of the job (manual, 23/12/2026): all four tasks green in about
  2 minutes (bronze 40.7s, silver 32.5s, gold 30.6s, governance 14.3s).
  Silver read 8,579 rows and wrote 8,191. The live job's trigger is now
  Sunday 16:00 Australia/Brisbane.
- Screenshots added to `docs/images/` and stripped with
  `scripts/image_metadata.py --strip` (both had an `eXIf` chunk):
  `job_run_timeline.png` in the README's "How it runs" and
  `quarantine_summary.png` at the quarantine marker, and `lineage.png`
  (bronze -> silver -> gold in Catalog Explorer) at the lineage marker. The
  quarantine query leaves ABNs out.
- The UI job has no task timeouts and no job parameter, so `databricks.yml`
  dropped both (the notebooks' `catalog` widget defaults to `workspace`).
  The 2 hour job timeout is what stops a hang. The tests, the README's
  table and UI steps, and the DECISIONS retry entry match.
- Confirmed in Databricks: max concurrent runs 1, failure email, 2 hour job
  timeout, and a 10 minute run-duration warning, now also in
  `databricks.yml` (`health` rule), the README and a DECISIONS entry, with a
  test. The duration warning also sends an email
  (`on_duration_warning_threshold_exceeded`). The job page shows the next
  run as Sunday 16:00.
- First run output: 01_bronze printed `skipped` for all 4 files; silver
  8,191 and quarantine 388; the gold reconciliation was 12 x true (3 tables
  x 4 departments); 04_governance printed `0 statement(s) to run` and
  `ABN mask: on`.
- Two DECISIONS entries from the first run: what `invalid_abn` found in the
  Energy file (4 of the 5 invalid ABNs have 10 digits, and every Energy ABN
  has thousands separators, so the department's spreadsheet stored them as
  numbers), and the known gap that quarantine still holds raw ABNs in its
  reason text and `_bronze_row`.
- Next: check the first Sunday scheduled run, then P1-F.

## 23/12/2026 · P1-D: dashboard screenshots

- Added the version 2 dashboard screenshots to `docs/images/`: the full
  view, the four charts and the three counters.
- The README shows the full dashboard in place of `[SCREENSHOT: dashboard]`.
  The lineage and quarantine markers are still to fill.
- `docs/DASHBOARD.md` shows each chart under its own heading, with alt text
  that gives the chart's numbers. Version 2 is marked done apart from step 4,
  the custom theme. Where the build differs from the plan, it says so: three
  counters instead of four, and the axis names Databricks kept.
- The eight PNGs have no metadata: the macOS screenshot data (EXIF and
  XMP) was stripped with sharp, the way the portfolio site does it.
- Next: step 4 (theme), the lineage and quarantine screenshots, then P1-E.

## 22/12/2026 · P1-D follow-ups: ABN mask on every run, dashboard

- The ABN mask is now part of `04_governance`'s plan. `mask_plan()` reads
  `information_schema.column_masks` and `routines` and returns
  `CREATE OR REPLACE FUNCTION` when the function is missing or out of date
  (its comment carries a fingerprint of its body) and `SET MASK` when the
  column has lost its mask, for example after `02_silver` replaced the
  table. Both are counted in the `statement(s) to run` line. A refusal is
  still printed and doesn't stop the run.
- Every notebook's header states the run order, 01_bronze -> 02_silver ->
  03_gold -> 04_governance, and says what to run next. So does the README.
  A test checks the headers.
- Added `docs/DASHBOARD.md` (the dashboard's design, build steps and check
  values) after a Humanizer pass. Every number and query is unchanged; two
  sentences that overstated what is reconciled were corrected.
- `dashboards/queries.sql` now holds the dashboard's four queries, copied
  exactly. All check values in DASHBOARD.md match gold built locally from
  the raw files. Query 4 uses `QUALIFY`, which open source Spark can't parse,
  so `scripts/check_gold_on_raw.py` skips it; a subquery version gave the
  same values.
- 10 new tests for the mask plan and the run order. 219 in all.
- Ran 04_governance in Free Edition: comments and tags applied, the mask
  works (131 masked, 8060 null, 0 visible), but reading the mask state
  failed because Free Edition's `information_schema.column_masks` has no
  `mask_catalog` or `mask_schema`. The query now reads `mask_name` and
  `mask_full_name()` accepts a full or bare function name. 6 new tests,
  225 in all. Results are in DECISIONS.md.
- Second Databricks run on d513e8a, after 01 -> 02 -> 03 with the mask on:
  04 found nothing to do (`0 statement(s) to run`), the mask was still on
  (131 masked, 8060 null, 0 visible). Overwriting silver and gold keeps
  comments, tags and the mask on Free Edition. DECISIONS.md records it.
- The 02, 03 and 04 notebook headers, the README and the `mask_plan()`
  docstring now say what Free Edition does: a rebuild keeps comments, tags
  and the mask, and 04 is a safety net for other workspaces.
- Next: P1-E, a job that runs 01 -> 02 -> 03 -> 04.

## 21/12/2026 · P1-D Governance and README draft

- Added `src/finpipe/governance.py`: a comment for every bronze, silver and
  gold table and every gold column, and the tags `layer`, `source`, `licence`
  and `contains_sole_traders` (true on bronze and silver, false on gold).
  `plan()` compares them with what the catalog holds and returns only the SQL
  for what differs.
- Added `notebooks/04_governance.py`. It reads the catalog's
  `information_schema`, runs the plan, then reads again and stops if anything
  still differs. A second run prints `0 statement(s) to run`. Its last cell
  tries a column mask on `silver.contracts.supplier_abn` (only `engineers`
  see it) in a `try` block.
- Added `sql/grants.sql`, the role design as SQL, run by no notebook:
  engineers read and write bronze and silver and read gold, analysts read
  gold only. Engineers also get read and write on the `bronze.landing`
  volume, which the brief didn't list.
- Drafted `README.md` for reviewers, with the real numbers and
  `[SCREENSHOT: ...]` and `[DIAGRAM LINK]` markers to fill in.
- 31 new tests: every gold column comment matches a built gold column, every
  comment survives the SQL parser, the comment statements run on local
  Spark, the plan is empty when the catalog matches and changes only what
  differs, the mask's logic, and the grants file against the role design.
  209 in all.
- Not run in Databricks yet. The mask's outcome in DECISIONS.md is marked
  "not run yet" until it is.
- Next: run 04 in Databricks and record the mask outcome, add the
  screenshots, then P1-E (job and schedule, with 04 after 03).

## 21/12/2026 · P1-C Gold

- Added `src/finpipe/gold.py`: four gold tables built from `silver.contracts`.
  `spend_by_department_year` (gross, credits, net and $0 counts per
  Queensland financial year), `spend_by_category_band`,
  `procurement_method_mix` and `supplier_concentration`. Money is
  DECIMAL(18,2), shares DECIMAL(5,4). No gold table has a supplier name.
- Value shares use gross value, because a share of net value went past 100%
  in a year with large credits. `procurement_method_mix` has a `gross_value`
  column for this, and `spend_by_category_band` has `size_band_order` for
  sorting.
- Added `notebooks/03_gold.py`. It rebuilds gold, reads it back and stops if
  any department's contracts or net value differ from silver in any of the
  three tables that add up to silver.
- Every notebook now pins serverless environment 4 in its header.
  `environment.yml` is removed, and `tests/test_environment.py` checks each
  header against the `pyspark` pin.
- Added `dashboards/queries.sql`: four queries on gold tables for the
  dashboard, which will be built by hand.
- Added `scripts/check_gold_on_raw.py`. On the real files every gold table
  reconciles with silver (8191 contracts, $2,439,543,143.25 net), and all four
  dashboard queries run on local Spark.
- 12-row fixture and 57 new tests: financial year edges, size band edges,
  credits, $0 values, shares, concentration, no supplier names, and
  reconciliation, including bronze to gold from the silver fixtures.
- After review: checked how much of the data has a procurement method. In
  the raw files 8,123 of 8,579 rows (94.7%) have none, and no column about
  tenders, offers or procurement fills the gap. Recorded in DECISIONS.md. The
  limited tender query now puts `method_published_share` and a `coverage`
  sentence next to each share, and the `procurement_method_mix` docs say how
  to read the shares. `Limited Market` stays as published.
- Next: run 03_gold in Databricks, build the dashboard, then P1-D (grants and
  lineage).

## 21/12/2026 · P1-B Silver: $0 contracts

- `value_is_zero` is now a warning called `value_not_stated`, so a $0 row stays
  in silver instead of going to quarantine. Running silver on the real files
  showed all 84 rows at $0 are from Environment, and 83 of them describe a
  standing offer arrangement (SOA).
- Added the silver column `is_value_not_stated`, true when the value is $0, so
  gold can leave these rows out of averages and value bands. The silver
  notebook and `scripts/check_silver_on_raw.py` now count it per department.
- On the real files: silver 8191 rows, quarantine 388 (was 8107 and 472).
- Next: check the one $0 row without SOA wording, then Brief P1-C, gold.

## 17/12/2026 · P1-B Silver

- Added `src/finpipe/schema.py`: the silver and quarantine schemas, and one
  column mapping per department layout, written as dicts.
- Added `src/finpipe/silver.py`: maps each bronze table to the silver schema,
  trims text (non-breaking spaces too), parses dates in eight day-first or ISO
  formats, parses money to DECIMAL(18,2) and cleans ABNs.
- Added `src/finpipe/rules.py`: nine rules. Errors send a row to
  `silver.contracts_quarantine` with the rule and a plain-English reason;
  warnings (blank ABN, value under $10,000) stay on the silver row.
- After review: negative values stay in silver with `is_variation_or_credit`
  (zero is still an error). A duplicate now needs every business field to
  match; the same contract ID with another value or date stays in silver with
  `is_variation`. `missing_abn` only warns for a source file that publishes
  ABNs: one with an ABN column and at least one value in it. Housing (no
  column) and Environment and Police (always blank) are recorded once in
  DECISIONS.md instead.
- Added `notebooks/02_silver.py`. It rebuilds both silver tables and prints
  counts per department and per rule, and stops if bronze rows don't equal
  silver plus quarantine.
- Pinned serverless environment 4 for both notebooks in `environment.yml`.
- Added four fixtures, one per layout, with 35 rows covering every date and
  money format the profile found plus the ones the code refuses. 103 new tests.
- Added `scripts/check_silver_on_raw.py` to check the assumptions against the
  real files on the Mac.
- Not run on the real files or in Databricks yet. The PR lists the steps.
- Next: Brief P1-C, gold tables and the dashboard.

## 17/12/2026 · P1-A Bronze

- Added `src/finpipe/bronze.py`: reads a raw CSV with every column as a string,
  adds `_source_file` and `_loaded_at`, and appends it to the table for its
  department layout. A file that is already loaded is skipped.
- Added `notebooks/01_bronze.py`, `scripts/profile_raw.py`, two fixtures and
  15 tests.
- Filled in SOURCES.md and started DECISIONS.md.
- Checked on the four real files with local Spark: 8579 rows loaded, every cell
  matches Python's own CSV parser, and a second load added no rows.
- Not run in Databricks yet. To do that: pull the branch in the Git folder,
  upload the four CSVs to `/Volumes/workspace/bronze/landing` and run
  `notebooks/01_bronze.py` twice. The second run should skip all four files.
  If the volume does not exist yet, the first run creates it and stops, asking
  for files.
- Next: Brief P1-B, silver.

## 17/12/2026 · Starter kit

- Added CLAUDE.md, CI (ruff + pytest on Linux with Java for PySpark),
  SOURCES.md, this log.
- Next: Brief P1-A, bronze ingestion and the first tests.

## Plan

- [x] P1-A · Bronze: read each raw CSV as-is, add _source_file and _loaded_at
- [x] P1-B · Silver: conform department layouts to one schema, quality rules,
      quarantine table
- [x] P1-C · Gold: reporting tables + SQL dashboard queries (dashboard built by hand)
- [x] P1-D · Unity Catalog comments, tags and grants as SQL (lineage
      screenshots still to add to the README)
- [ ] P1-E · Deploy and schedule the job (job created in the UI; waiting
      for the first run)
- [ ] P1-F · README for reviewers (draft in P1-D)

## Lessons

(newest first)

### 23/12/2026 · P1-E

- Photon, the engine Databricks serverless runs on, doesn't support every
  expression. What it can't run falls back to the slower engine, and the
  query details say so. The message names the operator (Window), not the
  expression, so the query profile is where to find which one before
  rewriting anything.
- Thousands separators in an ID column mean the publisher's spreadsheet
  stored it as a number. A strict format check on IDs finds export
  problems like this at the source, where a lenient one would let a wrong
  ID through.
- An "Optimize query" suggestion made in the workspace skips the PR and the
  tests, and with a Git-source job it wouldn't reach the scheduled run
  either. Changes go through the repo.
- A job with a Git source runs what's on `main` in GitHub, not what's in
  the workspace's Git folder. Merged code reaches the next run on its own,
  and a branch checked out in the Git folder for testing can't reach the
  schedule.
- A job's concurrent run limit is per job. Creating the same job twice, once
  from the bundle and once in the UI, would let two runs overlap even with
  the limit at 1. Pick one way and delete the other.
- To strip metadata from a PNG without any risk to the image, don't decode
  it. Dropping chunks leaves the pixel data byte for byte as it was, so no
  setting can lower quality or switch to a palette.

### 22/12/2026 · P1-D follow-ups

- Putting something back on every run fixes a rebuild that removes it, but
  not one that fails because of it. The mask is re-applied after 02_silver,
  but if 02_silver refuses to replace a masked table, only a change to 02
  will fix that. On Free Edition neither happens: the mask survives the
  rebuild.
- To check a function in the catalog is the right version, compare
  something you wrote and the catalog keeps as written. The catalog may
  store a function's body in its own format, but not its comment, so the
  comment carries a fingerprint of the body.
- Databricks SQL is not open source Spark SQL. `QUALIFY` runs in the
  dashboard and fails locally, so a local check of dashboard queries has to
  know which ones it can't run, and say so instead of failing.
- Databricks' documented `information_schema` columns aren't always the
  ones Free Edition has. `column_masks` lacks `mask_catalog` and
  `mask_schema`. Catching the error kept the run going. A query against
  `information_schema` isn't proven until it has run in the workspace.
- Databricks keeps imported Python modules for the whole session. After a
  Git pull, a notebook that imports `finpipe` still runs the old code until
  the session restarts. Use "Clear state and run all", not "Run all".

### 21/12/2026 · P1-D Governance

- `COMMENT ON` with the same text leaves the same comment, but it can still
  add a version to the table's history. For a second run to change nothing,
  the notebook compares with the catalog first and only runs what differs.
- A mask on one column covers one copy of the data. The same ABNs are in
  quarantine, both parsed and inside the JSON of the bronze row, and in
  bronze. Deciding who can see ABNs means listing every table that holds
  them; here the grants do most of the work.
- Don't print what you're protecting. The first draft of the mask check
  showed a few ABN values to prove the mask worked; counts prove it as well.
- A grants file that can't be run here can still be tested as text: the test
  reads it and checks the role design, so a change that gives analysts
  silver fails CI.

### 21/12/2026 · P1-C Gold

- A share of a net total can go past 100%. One year with credits almost as
  large as its contracts turned a 60% share into 5087%, which also overflows
  DECIMAL(5,4). Working the fixture's expected values out by hand found this
  before any code ran.
- A `Column` can't be built at import time in open source PySpark: it needs a
  running SparkContext. Module-level `F.col(...)` constants fail when the test
  file is collected, so they became small functions.
- The gold check reads the tables back from the catalog before comparing them
  with silver, so it checks what was written, not what was worked out in
  memory.
- Before reporting a share, check how much of the data it covers. The limited
  tender share looked like a finding, but it describes about one contract in
  twenty, because most rows have no procurement method.
- A setting in a separate file has to be picked in the UI before it applies,
  so the repo can't show whether it's in use. A header in the notebook file
  travels with the notebook, and a test can read it.

### 21/12/2026 · P1-B Silver: $0 contracts

- A value that looks wrong can be how the publisher records something. $0
  looked like a typo, but in the real files it marks a standing offer
  arrangement, where the money is spent later through separate orders. Before
  making a rule an error, profile the rows it would quarantine and read a few.

### 17/12/2026 · P1-B Silver

- Open source Spark 4.0 has no `try_to_date`. `to_date(try_to_timestamp(...))`
  does the same job. ANSI mode is on by default, so a plain `cast` of bad text
  stops the whole job; `try_cast` returns null and lets a rule explain why.
- `from_utc_timestamp(current_timestamp(), ...)` is only right when the session
  runs in UTC. `convert_timezone` from the session's own zone works anywhere,
  and a test now runs it in three zones.
- Severity has to come from the profile. A blank ABN as an error would have sent
  three of the four departments to quarantine.
- Some values that look wrong carry meaning. A negative contract value is a
  credit or a reduced variation, and quarantining it would overstate every
  total. A repeated contract ID can be a contract that changed, not a copy, so
  only rows that match on every field count as duplicates.
- A warning that fires on every row from a source says something about the
  source, not the rows. Writing it down once per source keeps the row warnings
  for the blanks that need a look.
- Matching totals don't prove each row went to one place: one row lost and
  another written twice still add up. A fingerprint of each bronze row
  (`_row_hash`) lets the test compare the rows themselves.

### 17/12/2026 · P1-A Bronze

- A `.csv` file is not always a plain table. The Police file has 9 records of
  title and legend above its header, and the Energy file is Windows-1252, not
  UTF-8. Profiling the files before writing the reader showed both.
- Spark 4 rejects Windows-1252 with an error. A small test that wrote an en dash
  in that encoding found this before the real file did.
- Line counts are not row counts. The Housing file has 6109 line breaks but 4949
  contracts, because some descriptions run over several lines.
- Spark's default CSV mode drops extra fields without saying so. `FAILFAST` turns
  that into an error.
