# databricks-finance-pipeline

A bronze / silver / gold data pipeline on Databricks Free Edition, built on
real Queensland Government contract disclosure reports. Four departments
publish the contracts they award over $10,000, each in its own CSV layout.
The pipeline loads them as published, brings them into one checked schema,
and builds reporting tables that reconcile with the checked data.

It is a portfolio project, modelled on Option A of QTC's Data & Analytics
internship: collecting, transforming and organising financial data, checking
its quality and accuracy, building reusable datasets for reporting, and
documenting the process on a cloud platform. The scale is small: four files
and 8,579 rows. It is not affiliated with QTC or the Queensland Government.

[DIAGRAM LINK]

## Architecture

```
open data CSVs (data.qld.gov.au, data.gov.au)
      │  uploaded by hand
      ▼
/Volumes/workspace/bronze/landing
      │  notebooks/01_bronze.py
      ▼
bronze.contracts_{housing,environment,police,energy}   append only, every column text
      │  notebooks/02_silver.py
      ▼
silver.contracts  +  silver.contracts_quarantine       one schema, typed, quality rules
      │  notebooks/03_gold.py
      ▼
gold.spend_by_department_year                          reporting tables, no supplier names
gold.spend_by_category_band
gold.procurement_method_mix
gold.supplier_concentration
      │
      ▼
Databricks SQL dashboard (dashboards/queries.sql)
```

- **Bronze** keeps each file as published: one table per department layout,
  every column a string, plus `_source_file` and `_loaded_at`. Rows are only
  ever appended, and a file that's already loaded is skipped.
- **Silver** maps the four layouts onto one schema, parses dates, money and
  ABNs, and runs the quality rules. A row that fails a rule goes to
  `contracts_quarantine` with the rule name, a plain-English reason and the
  bronze row as published. Nothing is dropped.
- **Gold** holds four reporting tables built only from `silver.contracts`.
  After writing them, the notebook reads them back and stops if any
  department's count or net value differs from silver.
- **Unity Catalog** holds all of it in the Free Edition's default catalog,
  `workspace`. `notebooks/04_governance.py` writes a comment on every table
  and every gold column and tags each table with its layer, source, licence
  and whether it may contain sole traders. It also masks `supplier_abn` in
  `silver.contracts` for anyone outside the `engineers` group.
  `sql/grants.sql` sets out the role design.

The transformations are plain Python functions in `src/finpipe/` that take
and return DataFrames. The notebooks are thin wrappers around them, so the
same code runs in Databricks and in the local tests.

![Lineage graph in Databricks Catalog Explorer. Four bronze tables, contracts_environment, contracts_energy, contracts_police and contracts_housing, each with its own published columns, all feed silver.contracts (18 columns, from department to contract_value). silver.contracts feeds gold.spend_by_department_year (7 columns: department, financial_year, contracts, gross_value, credits, net_value, value_not_stated), which leads to a Consumers box. Each table shows its owner and the contains_sole_traders tag: true on bronze and silver, false on gold.](docs/images/lineage.png)

## Results

On the four source files:

| | Rows |
|---|---|
| Bronze (as published) | 8,579 |
| Silver contracts | 8,191 |
| Quarantine | 388 (383 `duplicate_contract`, 5 `invalid_abn`) |

Every bronze row is in exactly one of silver or quarantine, and the silver
notebook stops if a department's counts don't add up.

![Quarantine summary from Databricks, one row per department and rule. Energy, invalid_abn, 5 rows: the supplier ABN is not 11 digits or fails the ATO checksum. Environment, duplicate_contract, 9 rows. Housing, duplicate_contract, 2 rows. Police, duplicate_contract, 372 rows. Each duplicate reason says every field matches another contract in that department and names the file whose first copy is kept in silver.](docs/images/quarantine_summary.png)

The query behind this screenshot writes its own reason for `invalid_abn`, so
no ABN appears in it. The stored `reason` and `_bronze_row` do hold the
published ABN; see "Known gap" in [`docs/DECISIONS.md`](docs/DECISIONS.md).

**Gold reconciles to silver.** Net value across the four departments is
$2,439,543,143.25. All three gold tables that split silver into groups add
back up to that total and to 8,191 contracts, per department. The check runs
every time the gold notebook does.

**84 contracts are $0, and the pipeline keeps them.** All 84 are from
Environment, and 83 of them describe a standing offer arrangement (SOA): a
supplier panel where the money is spent later through separate orders. A
first version of the rules sent them to quarantine. They now stay in silver
with a flag, and gold leaves them out of averages and puts them in their own
size band. The one $0 row without SOA wording is listed for a check against
the source.

**Most contracts don't say how they were procured.** 8,123 of the 8,579 raw
rows (94.7%) have no procurement method, and no other column in the files
fills the gap. A limited tender share looked like a finding until this came
out. It describes about one contract in twenty, so the dashboard shows each
share next to how many contracts it covers.

**Top 10 supplier shares.** The share of each department's gross value in a
financial year that went to its 10 largest suppliers, for years with more
than 10 suppliers:

| Department | Financial year | Suppliers | Top 10 share |
|---|---|---|---|
| Energy | 2022-23 | 15 | 93.44% |
| Energy | 2023-24 | 84 | 68.55% |
| Environment | 2023-24 | 12 | 99.09% |
| Environment | 2024-25 | 668 | 27.76% |
| Housing | 2023-24 | 19 | 92.19% |
| Housing | 2024-25 | 1,374 | 64.23% |
| Police | 2023-24 | 603 | 42.24% |

Read these with care:

- Each file covers a different period, so a year isn't always a full year of
  a department's spending. The Energy file covers January to June 2024, and
  the Housing file has awards up to 31/10/2024. See `docs/SOURCES.md`.
- The years with 12 to 19 suppliers hold older contracts that turned up in a
  later report, so their high shares say little.
- Suppliers are matched on name, because most sources publish no ABN. One
  supplier written two ways counts as two.

Gold has no supplier names, only counts and shares (see below).

![The Databricks dashboard Queensland Government contract disclosures. A title line reads 8,579 rows from 4 departments, 8,191 reported, 388 quarantined with a reason. Counters show net contract value $2.44B, 8,191 contracts reported and 4 departments. Four charts follow: net contract value by department, each department's value by contract size, limited tender share where a method is published, and the share of value going to each department's top 10 suppliers.](docs/images/full_dashboard.png)

## Engineering decisions

The full reasoning is in [`docs/DECISIONS.md`](docs/DECISIONS.md). The main
ones:

- **Bronze is text, one table per layout.** Type inference guesses, and a
  guess can lose a leading zero. Each department keeps its own columns, and
  mapping them is silver's job. The CSV reader fails on a malformed row,
  because Spark's default mode drops extra fields without an error.
- **Profile before writing a rule.** Negative values are credits, a repeated
  contract ID can be a variation, a blank ABN means something different in a
  file that never publishes ABNs, and $0 marks a standing offer. Each of
  these was found in the real files before the rule was written, or after it
  quarantined rows it shouldn't have.
- **Formats that could be read two ways are refused.** A two-digit year or a
  month-first date goes to quarantine rather than being guessed.
- **Money is `DECIMAL(18,2)`, never float.** Shares are `DECIMAL(5,4)` and
  use gross value: in one test year credits nearly cancelled the contracts,
  and a share of net value came out at 5087%.
- **No supplier names in gold.** Some suppliers are sole traders, so spend
  by supplier would be spend by person. Gold counts suppliers but never names
  them, and a test checks every text value in gold against the fixture's
  supplier names.
- **Grants as SQL, not run.** Free Edition has one user. `sql/grants.sql`
  gives engineers read and write on bronze and silver and read on gold, and
  analysts read on gold only, since bronze and silver hold names and ABNs. A
  test checks the file follows that design. The governance notebook also
  puts a column mask on `supplier_abn` and checks it on every run. On Free
  Edition a silver rebuild keeps the mask, so the check is a safety net for
  workspaces where it doesn't. If a workspace refuses the mask, the notebook
  prints the error and carries on.
- **Pinned environment.** Each notebook's header pins serverless environment
  4 (Spark 4.0), and a test keeps it in line with the `pyspark` pin.

## How to run

Locally (Python 3.12, [uv](https://docs.astral.sh/uv/), Java 17 for
PySpark):

```
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

The tests use small hand-made fixtures in `tests/fixtures`. To run the whole
pipeline on the real files with local Spark, download them (see
`docs/SOURCES.md`) into `data/raw`, which is gitignored, then:

```
uv run python scripts/check_silver_on_raw.py
uv run python scripts/check_gold_on_raw.py
```

In Databricks Free Edition:

1. Link this repo as a Git folder.
2. Run `notebooks/01_bronze.py` once. It creates the `bronze.landing` volume
   and stops, asking for files.
3. Upload the four CSVs to `/Volumes/workspace/bronze/landing`.
4. Run the notebooks in this order: `01_bronze` -> `02_silver` ->
   `03_gold` -> `04_governance`. Each takes a `catalog` widget, `workspace`
   by default. 02 and 03 replace their tables. On Free Edition the tables
   keep their comments, tags and ABN mask, and 04 then reports
   `0 statement(s) to run`. Run 04 after every rebuild anyway: in another
   workspace it puts back whatever a rebuild drops. All four are safe to run
   twice. After a Git pull, use "Clear state and run all" so the notebooks
   import the new code.
5. Build the dashboard from the queries in `dashboards/queries.sql`.
   [`docs/DASHBOARD.md`](docs/DASHBOARD.md) explains the design and the
   build steps, with check values for every query.

CI (GitHub Actions) runs ruff, the tests and the image metadata check on
every pull request.

## How it runs

One Databricks job, `finpipe weekly`, runs the four notebooks as four tasks.
Run order: 01_bronze -> 02_silver -> 03_gold -> 04_governance. Each task
starts only when the one before it has succeeded, so a failure in silver
leaves gold as it was.

| Setting | Value |
|---|---|
| Source | Git provider: this repo on GitHub, branch `main` |
| Schedule | Sundays at 16:00, Australia/Brisbane |
| Compute | Serverless, Notebook Environment: each notebook's header sets its environment (4) |
| Auto-optimization | Off, so a failed task is retried only as set below |
| Retries | 1 per task, after 5 minutes |
| Timeout | 2 hours for the whole run; no timeout per task |
| Duration warning | Email when a run passes 10 minutes (a normal run takes about 2) |
| Concurrent runs | 1 |
| Failure email | The workspace user who creates the job |
| Parameter | None: each notebook's `catalog` widget defaults to `workspace` |

Each run takes the notebooks from `main` on GitHub, so a merged pull request
reaches the next run without pulling the Git folder or deploying anything.

The first run (manual, 23/12/2026) took about two minutes, with each task
starting when the one before it finished:

![Run timeline of the finpipe weekly job on 23/12/2026. Four green bars, one per task, each starting when the one before ends: bronze 40.7s, silver 32.5s, gold 30.6s, governance 14.3s. Silver has a hint marker, Databricks' Photon suggestion.](docs/images/job_run_timeline.png)

I created the job in the Jobs UI. [`databricks.yml`](databricks.yml) holds
the same settings as a Databricks Asset Bundle, and `tests/test_job.py`
checks them: the tasks run in the order above, every task points at a
notebook in `notebooks/`, and the source, schedule, retries and the other
settings match the table. The bundle isn't deployed. Deploying it as well
would make a second copy of the job, and the concurrent run limit only
applies within one job, so the two copies could overlap. The reasons for
these settings are in [`docs/DECISIONS.md`](docs/DECISIONS.md).

New files still go into `/Volumes/workspace/bronze/landing` by hand. A week
with no new files is fine: bronze skips the files it already has, and
silver, gold and governance rebuild to the same result.

To create the job in the Jobs UI:

1. Jobs & Pipelines -> Create -> Job. Name it `finpipe weekly`.
2. First task: name `bronze`, type Notebook, source Git provider. Link this
   repo's GitHub URL with branch `main`, then enter the path
   `notebooks/01_bronze` (no `.py`). Compute Serverless, environment
   Notebook Environment.
3. In the task's settings, set Retries to 1 with a 5 minute wait and turn
   serverless auto-optimization off. Leave the task timeout empty.
4. Add `silver` (02_silver), `gold` (03_gold) and `governance`
   (04_governance) the same way, each with "Depends on" set to the task
   before it.
5. Job details: no job parameter is needed. Each notebook's `catalog`
   widget defaults to `workspace`.
6. Schedules & Triggers -> Add trigger -> Scheduled. Switch to the cron
   syntax, enter `0 0 16 ? * SUN` and pick the Brisbane time zone.
7. Advanced settings: Maximum concurrent runs 1, a 2 hour timeout, and a
   duration warning at 10 minutes.
8. Job notifications: add your email for Failure and for Duration warning.
9. Click "Run now" and check that all four tasks succeed.

## Data and licence

All data is Queensland Government open data, published under
[Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/):

- Department of Housing, Local Government, Planning and Public Works
- Department of the Environment, Tourism, Science and Innovation
- Queensland Police Service (also filing IGEM's contracts)
- Department of Energy and Climate

[`docs/SOURCES.md`](docs/SOURCES.md) lists each file, its dataset page, the
period it covers and the date it was downloaded. The raw files are not in
this repo.

## Repo layout

```
databricks.yml     the weekly job, as a Databricks Asset Bundle
src/finpipe/       bronze.py, silver.py, gold.py, rules.py, schema.py, governance.py
notebooks/         01_bronze, 02_silver, 03_gold, 04_governance
sql/grants.sql     role design (not run)
dashboards/        the dashboard's four queries
scripts/           profile and check the real files locally; check image metadata
tests/             pytest, local Spark, fixtures per layout
docs/              PROGRESS.md (log and lessons), DECISIONS.md, SOURCES.md, DASHBOARD.md
```
