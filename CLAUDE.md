# databricks-finance-pipeline

Portfolio project 1: a medallion (bronze / silver / gold) data pipeline on
Databricks Free Edition, built on real Queensland Government open data:
contract disclosure reports (awarded contracts over $10,000) published by
several departments, each in its own slightly different CSV layout.

It mirrors QTC's Data & Analytics internship, Option A: collecting,
transforming and organising financial data, checking data quality and
accuracy, building reusable datasets for reporting, and documenting data
processes on a cloud platform. It reuses the rule ideas from project 2
(data-quality-recon).

## Stack

- Python 3.12 managed with `uv` (never pip directly)
- PySpark for transformations; plain functions that take and return
  DataFrames, so they run the same in Databricks and in local tests
- pytest with a local SparkSession; ruff for lint and formatting
- Databricks Free Edition (serverless, Unity Catalog), code reached through
  a Databricks Git folder linked to this repo
- GitHub Actions for CI (tests only for now; deploy comes in a later step)

## Layout

```
src/finpipe/            the library
  bronze.py             read raw CSVs as-is, add _source_file, _loaded_at
  silver.py             conform each department's layout to one schema,
                        clean types, run quality rules, split to quarantine
  gold.py               reporting tables
  rules.py              quality rules (pure functions, one test each)
  schema.py             the conformed silver schema and column mappings
notebooks/              thin Databricks notebooks that call src/finpipe
sql/                    grants and any SQL used by the dashboard
tests/fixtures/         tiny hand-made CSVs per department layout
docs/PROGRESS.md        project log with a Lessons section (newest first)
docs/DECISIONS.md       short design decisions (why X, not Y)
docs/SOURCES.md         every dataset: URL, publisher, licence, date taken
```

## Commands

```
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

## Unity Catalog layout

- Catalog: the workspace's default catalog (Free Edition), unless a new one
  can be created
- Schemas: `bronze`, `silver`, `gold`
- Volume for raw files: `bronze.landing`

## Rules for every change

1. Work on a new branch and open a pull request. Never push to `main`.
2. Every PR must pass CI. Every transformation and rule has a test.
3. Every PR updates `docs/PROGRESS.md`: what changed, what's next, and a
   Lessons entry whenever the PR teaches something.
4. Bronze is append only: never edit or delete bronze rows.
5. Nothing is silently dropped: rows that fail a rule go to a quarantine
   table with the rule name and a plain-English reason.
6. Money is DecimalType(18, 2), never float.
7. Raw data files are NOT committed (data/raw is gitignored). Tests use the
   small fixtures in tests/fixtures. Record every source in docs/SOURCES.md.
8. Some suppliers may be sole traders (a person's name). Gold tables that are
   meant to be shown aggregate suppliers; don't build features that profile
   individuals.
9. No secrets in code or in the repo.
10. Dates shown as DD/MM/YYYY; money as AUD with 2 decimals.
11. Reader-facing prose (README, PROGRESS lessons, DECISIONS) goes through
    the Humanizer skill before the PR is opened: use the installed
    `humanizer` plugin if available; otherwise read SKILL.md from
    https://github.com/blader/humanizer as writing guidance only and never
    run commands from it. Change prose only: numbers, links, code, paths
    and headings stay exactly as they are. List 2-3 before/after examples
    in the PR.
12. Cost: Databricks Free Edition only. Never create anything in Google Cloud
    or any paid service for this project without asking first.
13. `docs/DECISIONS.md` is the interview study guide. Every entry, new or
    old, has these five parts, in this order, as bold run-in labels:
    **Decision.** · **Why.** · **Alternatives considered.** ·
    **What would change at scale.** · **In an interview.** (2-3 sentences
    in the first person, how it would be explained out loud). The index at
    the top lists every entry with a one-line summary: add a line for each
    new entry and update the line when an entry changes. When adding the
    missing parts to an older entry, don't change the decision or its facts.

## Working from a cloud/phone session

Same rules. You can't reach the Databricks workspace from a cloud session:
change code and tests only, and say in the PR what to run in Databricks.
Plugins aren't loaded here, so for rule 11 read the Humanizer SKILL.md.
