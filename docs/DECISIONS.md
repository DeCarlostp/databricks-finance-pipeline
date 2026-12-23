# Design decisions

Newest section at the bottom. Each one says what was chosen and why.

## Bronze (P1-A)

### How the department layouts differ

From `uv run python scripts/profile_raw.py` on the four files in `data/raw`:

| | Housing | Environment | Police | Energy |
|---|---|---|---|---|
| Rows | 4949 | 940 | 2523 | 167 |
| Columns | 17 | 25 | 29 (4 have no heading) | 23 |
| Encoding | UTF-8 | UTF-8 | UTF-8 | Windows-1252 |
| Records above the header | 0 | 0 | 9 (title and legend) | 0 |
| Agency column | `Agency name` | `Agency (Dept or Stat Body)` | `Agency (Dept or Stat Body)` | `Agency name` |
| Contract ID | none | `Contract reference number`, always empty | `Contract reference number`, always empty | `Contract ID`, always filled |
| Award date sample | `9/02/2018` | `31/7/2024` | `10/07/2023` | `8/09/2020` |
| Value sample | `$3,640,884` | `$432,571` and ` $1,666,152.52 ` | ` $18,480.00 ` | ` $61,339.74 ` and `-$49,410.28 ` |
| Commence and finish dates | no such columns | always empty | always empty | mostly filled |
| Supplier ABN | no such column | always empty | always empty | 136 of 167, with commas (`68,143,449,067`) |

Silver has to deal with these:

- The limited tendering reason has three different headings.
- Every award date is day/month/year, but Environment leaves out the leading
  zero in the month.
- Values have dollar signs, thousands commas and sometimes spaces around them.
  Environment and Energy also have negative values.
- 357 Police rows have non-breaking spaces after `QPS`, which a plain trim
  does not remove.

### Why every bronze column is a string

Type inference guesses. Spark would read `$432,571` as text anyway, but it could
turn an ID into a number and lose a leading zero. Bronze keeps the published
text, so silver can be fixed and run again without going back to the CSV.
Parsing happens in silver, where a value that fails can go to quarantine with a
reason.

The one thing that changes is the column names. Delta tables do not accept
spaces or brackets in names by default, so `Agency (Dept or Stat Body)` becomes
`agency_dept_or_stat_body`. `scripts/profile_raw.py` prints both names. Empty
cells are stored as null.

### Why one table per layout

With a single table, bronze would have to map the layouts to each other before
loading, and it would no longer be raw. Separate tables keep each department's
own columns. The mapping is silver's job.

A file is matched on its full list of columns. If a department changes its
template, the load stops with `UnknownLayoutError` until someone adds the new
layout to `LAYOUTS` in `src/finpipe/bronze.py`.

### Why loads are idempotent

Jobs get retried and notebooks get run twice. Bronze is append only, so we could
not delete the duplicates afterwards. Before appending, `load_file` checks
whether the table already has rows with the same `_source_file`, and skips the
file if it does.

The check uses the file's path, not its contents. A corrected file uploaded
under the same name is skipped, so give it a new name. The same file uploaded
under two names is loaded twice. The check also assumes one load at a time.

### Why the CSV reader is set up this way

- `multiLine` is on because some contract descriptions contain line breaks.
- `FAILFAST` stops the load if a row has too many or too few fields. Spark's
  default mode would cut off the extra fields without an error.
- The header is found by looking for the award date column. Open source Spark
  cannot skip the 9 records above the Police header, and the Databricks
  `skipRows` option would not run in local tests. Those 9 records are the
  template's title and legend, so they are not loaded.
- Spark 4 refuses Windows-1252, which the Energy file uses. It is read as
  ISO-8859-1 and the characters that differ are swapped back.

### Why PySpark 4.0

Databricks serverless environment 4 uses Python 3.12 and Databricks Connect 17,
which is the Spark 4.0 line. Newer environments exist, but code that runs on 4.0
should also run on them.

## Silver (P1-B)

### Why a mapping per layout

Each department layout has its own dict in `src/finpipe/schema.py`, saying which
bronze column feeds each silver column, or `None` when the department doesn't
publish it. A new layout needs one more dict and one fixture. The parsing code
stays as it is.

Parsing is shared. Dates, money and ABNs go through the same functions whatever
the layout, because the profile showed the formats overlap: every department
writes day/month/year and dollar amounts with commas. A per-layout date format
would break the first time a department changed how it wrote one row.

A test checks every mapping against `LAYOUTS` in `bronze.py`, so a renamed
bronze column fails CI instead of turning into a column of nulls.

### Why quarantine instead of dropping

Nobody can see a dropped row. If a total looks low, you can't tell whether there
were fewer contracts or the pipeline threw some away. Every bronze row ends up
in exactly one of `silver.contracts` or `silver.contracts_quarantine`, and the
notebook stops if the counts don't add up.

A quarantined row keeps the rule that sent it there, a reason in plain English,
every other issue found, and the bronze row as published (`_bronze_row`, as
JSON). Someone can read the reason, fix the source or the rule, and rerun
silver. Silver is rebuilt from bronze each time, so nothing has to be patched by
hand.

### Why a blank ABN is a warning, and only where a source publishes ABNs

A source file publishes ABNs when its layout has an ABN column and at least one
row in the file has a value in it. Silver decides this for each file every time
it runs (`abn_published_by_source` in `silver.py`).

Which sources publish ABNs, from the profile of the files in `data/raw`:

| Source | ABN column | Filled | What silver does |
|---|---|---|---|
| Housing (`contracts_housing`) | none | n/a | ABN not published by this department. No per-row warning; `supplier_abn` is null. |
| Environment (`contracts_environment`) | `Supplier ABN` | 0 of 940 rows | ABN not published by this department. No per-row warning. |
| Police (`contracts_police`) | `Supplier ABN` | 0 of 2523 rows | ABN not published by this department. No per-row warning. |
| Energy (`contracts_energy`) | `Supplier ABN` | 136 of 167 rows | Published. Each blank row gets a `missing_abn` warning. |

A source that never fills in ABNs tells us something about the source, so it
is recorded here once. A warning on every one of its rows would repeat that
thousands of times and bury the blanks that matter. In a file where some rows
have an ABN, a blank one means a single supplier's ABN is missing, and that
row gets the warning.

If Environment or Police publish a file with some ABNs filled in, silver starts
warning on that file's blank rows without a code change. Their older files stay
as not published. Update this table when that happens.

A blank ABN is a warning, not an error. The contract still happened; we just
can't match the supplier on ABN.

An ABN that is there but fails the ATO's 11-digit checksum is wrong, and
anything joined on it would be wrong too. That is an error.

A value under $10,000 is a warning too. The contract is real; it may not have
needed disclosing.

### Why negative values stay in silver

Environment and Energy publish negative values. They are variations that
reduced a contract, or credits, and they are part of what was spent. Dropping
them, or sending them to quarantine, would make every total too high. They stay
in silver with `is_variation_or_credit = true`, and gold reports net totals,
which add them in.

A value of exactly $0 is a warning, not an error. See the next section.

### Why a $0 value is a warning

At first a $0 value was an error, on the guess that it was a placeholder or a
typo. Running silver on the real files showed 84 rows at $0, all from
Environment. In 83 of them the description says "Establishment of a Standing
Offer Arrangement (SOA)" or ends in "SOA". A standing offer arrangement sets up
a panel of suppliers, and the spending happens later through separate orders,
so $0 is the value the department publishes for it.

These rows now stay in silver with a `value_not_stated` warning and with
`is_value_not_stated = true`. Gold will leave them out of averages and value
bands, where a $0 would drag the numbers down.

The one $0 row that doesn't mention a standing offer (Environment, "Scientific
Modelling Activity Data Incident", 27/09/2024) gets the same warning. The PR
lists it so someone can check it against the source.

### What counts as a duplicate, and what is a variation

A row is a duplicate only when every business field matches another row in the
same department: agency, contract ID, supplier name, ABN, description, award
date, value, procurement method, limited tender reason and category
(`BUSINESS_FIELDS` in `schema.py`). Text is compared after trimming, and case
counts. The earliest loaded copy stays in silver and the others go to
quarantine as `duplicate_contract`. This is the same contract published twice,
for example when one file is loaded under two names.

A contract ID with more than one value or award date is a variation: the
department published the contract again after it changed. All those rows stay
in silver, and every row of that contract ID gets `is_variation = true`, since
the file doesn't say which one is the original. Rows without a contract ID are
never flagged, because there is nothing to link them by. The same ID with the
same value and date but other wording (a corrected description, say) is kept
too, without the flag.

Duplicates are only looked for among rows with no errors. Otherwise a broken
copy loaded first could push a good copy into quarantine and leave nothing in
silver.

### Why some formats are refused rather than guessed

A two-digit year (`1/2/24`), a month-first date, an Excel serial number, money
with more than two decimals or commas in odd places all go to quarantine. Each
could be read more than one way, and a wrong guess would look exactly like good
data. `scripts/check_silver_on_raw.py` lists every value that fails to parse, so
if the real files use one of these formats it can be added on purpose with a
test.

### Why the future-date check uses Brisbane time

Serverless sessions run in UTC. Between midnight and 10am in Brisbane, UTC is
still on the day before, so a contract awarded today would look like it's in the
future. `brisbane_today()` takes the date in Queensland whatever the session's
time zone.

### Why the serverless environment is pinned in a file

`environment.yml` sets serverless environment version 4, which is Spark 4.0, the
same line as the `pyspark` pin in `pyproject.toml`. Without it the notebooks run
on the workspace default, and a Databricks upgrade could change how dates parse
with no change in the repo. A test keeps the two pins together.

Replaced in P1-C: the pin now lives in each notebook's header. See below.

## Gold (P1-C)

### Why the environment is pinned in each notebook's header

`environment.yml` only took effect after someone picked it in each notebook's
Environment panel, so a notebook could run on another version and the repo
would never show it. Databricks also reads a header at the top of a notebook
file:

```
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
```

That header is now in every notebook and is the only place the environment is
set. `environment.yml` is gone. `tests/test_environment.py` reads the header of
every notebook in `notebooks/` and checks that its environment runs the same
Spark line as the `pyspark` pin in `pyproject.toml`. Moving to a new
environment means changing every header, the pin and the test's
`SPARK_FOR_ENVIRONMENT` table together.

### Financial year

Queensland's financial year runs from 1 July to 30 June. A contract belongs to
the year its `award_date` falls in, labelled like `2023-24`. A contract awarded
on 30/06/2024 is in 2023-24 and one awarded on 01/07/2024 is in 2024-25. The
award date is the only date every department publishes; commence and finish
dates are blank in three of the four sources.

Some years hold only one or two contracts (Energy 2014-15, Housing 2017-18).
These are older contracts that turn up in a later disclosure report. They are
kept, because they are real spending, but the supplier concentration query
leaves them out (see below).

### Size bands

| Band | Values |
|---|---|
| Credit | below $0 |
| Value not stated | exactly $0 |
| Under $10k | $0.01 to $9,999.99 |
| $10k-100k | $10,000 to $99,999.99 |
| $100k-1M | $100,000 to $999,999.99 |
| $1M-10M | $1,000,000 to $9,999,999.99 |
| $10M+ | $10,000,000 and over |

Each band starts at its lower bound, so $10,000 is in $10k-100k. Disclosure
starts at $10,000, which is why Under $10k exists at all: a few departments
publish smaller contracts, and silver keeps them with a warning.
`size_band_order` (1 to 7, in the order above) lets a chart sort the bands.

### $0 values and credits in gold

A $0 row is usually a standing offer arrangement (see Silver). In gold it
counts as a contract, is counted again in `value_not_stated`, sits in the
Value not stated band and is left out of every average. Averaging it in would
make a typical Environment contract look smaller than it is.

A negative row is a credit or a variation that reduced a contract. It counts as
a contract, adds into `net_value`, is shown on its own in `credits`, and has
its own Credit band. `gross_value` is the sum of positive values, so
`net_value = gross_value + credits` on every row.

Shares of value use gross value. A share of net value breaks when a year has
large credits: in the test fixture, Energy 2019-20 has $50,000 of contracts and
$49,410.28 of credits, so the Limited method's share of net value would be
5087%. Gross shares always fall between 0 and 1. `procurement_method_mix` has
both `value` (net, so the table adds up to silver) and `gross_value` (what the
share is worked out from).

### Procurement method labels

Departments spell the same method in different ways. Gold merges spellings that
differ only in case, and `Select` with `Selective`. A blank becomes
`Not published`, which is most rows: 7738 of 8191 in silver. Two values are kept
as published, because their meaning isn't certain: `N/A` (Energy, 4 rows) and
`Limited Market` (Police, 1 row). The `Limited Market` row has a limited
tendering reason filled in, as every `Limited` row does, but it stays as
published and the limited tender share doesn't count it.

### How much of the data has a procurement method

In the raw files, 8,123 of 8,579 rows (94.7%) have no procurement method: the
departments publish those rows with the method blank. In all four files, no
column whose name mentions tender, offer or procurement fills the gap:

| File | Rows | Method filled | Limited tender reason filled | Number of offers sought filled |
|---|---|---|---|---|
| Environment | 940 | 52 | 11 | 0 |
| Energy | 167 | 21 | 2 | 0 |
| Police | 2523 | 71 | 35 | 4 |
| Housing | 4949 | 312 | 137 | 13 |

The limited tender reason is never filled on a row where the method is blank,
in any file, so it can't stand in for the method. Number of offers sought is
filled on 17 rows, some of them free text. In Police, 4 rows marked `Open` or
`Select` have text in the reason column, which looks like a note in the wrong
column. They don't change the limited count.

So any share of procurement methods describes about one contract in twenty.
The dashboard's limited tender query divides by the contracts that publish a
method and puts that coverage, `method_published_share`, next to each share.
In `gold.procurement_method_mix`, the `Not published` row's
`share_of_contracts` is the part of the year with no method.

### No supplier names in gold

Some suppliers are sole traders, so a table of spend by supplier would be a
table of spend by person. Gold tables have no supplier name or ABN column, and
a test checks every text value in every gold table against the fixture's
supplier names.

`supplier_concentration` needs suppliers to rank them, so it matches them on
name (upper case, spaces collapsed; most sources have no ABN) and only returns
the count and the top 10's share. A department year with ten suppliers or
fewer always has a share of 1. The dashboard query leaves those years out,
which also keeps out the years with a single contract, where a department total
is in effect one supplier's total.

### Why gold is checked against silver

`notebooks/03_gold.py` reads the gold tables back after writing them and
compares, per department, the contracts and net value in each of
`spend_by_department_year`, `spend_by_category_band` and
`procurement_method_mix` with `silver.contracts`. If any line differs the run
stops. If a gold table drops a year or counts a contract twice, the run fails
before anyone builds a chart on it.

### Why there is no budget against actual table

The original plan had a budget against actual table. None of the four sources
publish budgets, so there is nothing to compare actual spend against. A table
with a made-up or mismatched budget would look like a finding without being
one, so it was dropped.

## Governance (P1-D)

### Why comments and tags come from code

The comments on every table and gold column, and the four tags, are written
in `src/finpipe/governance.py` and applied by `notebooks/04_governance.py`.
Text typed into Catalog Explorer can't be reviewed in a PR, and it may be
lost without a trace when a table is replaced. In the repo it is reviewed with the
code it describes, and a test checks that every documented gold column is a
real column of the table as `gold.py` builds it, so a renamed column fails CI.

Tags on every table:

| Tag | bronze | silver | gold |
|---|---|---|---|
| `layer` | `bronze` | `silver` | `gold` |
| `source` | `QLD contract disclosures` | same | same |
| `licence` | `CC BY 4.0` | same | same |
| `contains_sole_traders` | `true` | `true` | `false` |

`contains_sole_traders` is true on both silver tables. Quarantine has
supplier names and ABNs too, in its own columns and inside `_bronze_row`.

### Why the notebook compares before it writes

Running `COMMENT ON` with the same text twice leaves the same comment, but it
can still add a version to the table's history. The notebook reads what the
catalog holds now from `information_schema` (tables, columns, table_tags), and
`plan()` returns only the statements for comments and tags that differ. A
second run prints `0 statement(s) to run` and runs nothing. After running, the
notebook reads the catalog again and stops if anything still differs.

Tags whose keys aren't in `governance.py` are left alone, so a tag added by
hand stays. If a table is missing, the notebook stops and says to run 01 to 03
first.

Silver and gold are replaced on every run (`overwrite` with
`overwriteSchema`). Before this PR nobody had checked whether that clears
table and column comments, so the notebook was built not to depend on the
answer: run after 03_gold, it puts back whatever is gone. The job in P1-E
will run 04 after 03.

Result on Free Edition (22/12/2026): after 01 -> 02 -> 03, 04 printed
`0 statement(s) to run (0 comments and tags, 0 ABN mask)`. Overwriting
silver and gold keeps comments and tags, so 04 is a safety net.

### Why the grants are a SQL file nobody runs yet

Free Edition has one user, and the groups `engineers` and `analysts` may not
exist there. A `GRANT` to a missing group fails, so a notebook that ran
`sql/grants.sql` would fail on every run. The file records the design and can
be run in a workspace that has the groups. A test reads it and checks the
design: engineers get `USE SCHEMA`, `SELECT` and `MODIFY` on bronze and
silver and `SELECT` on gold; analysts get `SELECT` on gold and nothing on
bronze or silver; every grant has a comment above it.

Two choices in it:

- Grants are on schemas, not tables, so a new department layout in bronze
  doesn't need a new grant.
- Engineers also get `READ VOLUME` and `WRITE VOLUME` on `bronze.landing`,
  because they upload the raw files. The brief didn't list it, but without it
  nobody but the owner could load a file.

`MODIFY` on bronze allows `DELETE` and `UPDATE`. Bronze stays append only
because the loader only appends; the grant doesn't enforce it. Setting
`delta.appendOnly = true` on the bronze tables would; that's a possible next
step.

### The column mask on supplier_abn

`04_governance` puts a mask on `silver.contracts.supplier_abn`: a SQL
function, `silver.mask_supplier_abn`. Members of `engineers` see the ABN.
Anyone else sees `[masked]` where there is an ABN and null where the source
published none. A mask that returned null for everyone would make a hidden
ABN look like one that was never published.

`02_silver` replaces `silver.contracts` on every run. Before the first run
in Databricks it wasn't known whether that would remove the mask or fail
because the mask was there, so the mask is part of the plan, like the
comments. (On Free Edition it does neither; see the results below.) The notebook reads `information_schema.column_masks`
and `information_schema.routines`, and `mask_plan()` returns:

- `CREATE OR REPLACE FUNCTION` when the function is missing or is an older
  version. The function's comment ends with a fingerprint of its body
  (`Body` and 12 hex characters). The catalog may store the body in its own
  format, but it keeps the comment as written, so comparing comments says
  whether the function is this version.
- `SET MASK` when the column has no mask or another one, for example after
  02_silver has replaced the table.
- Nothing when both are in place, so a second run changes nothing.

The mask statements are counted with the comments and tags in the
`statement(s) to run` line. They run after the comments and tags, in a `try`
block: if Free Edition refuses, the notebook prints the error and still
succeeds, because the comments and tags matter more than the mask. If the
two `information_schema` views can't be read, the notebook says so and runs
the mask statements every time, which is safe but isn't idempotent. The
check after it prints counts only, never an ABN.

Run order: `01_bronze` -> `02_silver` -> `03_gold` -> `04_governance`. Each
notebook's header says so, and a test checks it. On Free Edition the mask
survives a silver rebuild, so ABNs are not unmasked between 02 and 04. In a
workspace where a rebuild did remove it, they would be until 04 ran; the
job in P1-E runs 04 straight after 03 for that reason.

Outcome of the first run in Free Edition (22/12/2026):

- Comments and tags were applied, and the check after the run found nothing
  left to change. The `licence` tag value `CC BY 4.0`, with its spaces and
  dot, was accepted.
- The mask works. As the workspace's only user, who isn't in `engineers`,
  `silver.contracts.supplier_abn` showed 131 masked, 8060 null
  (not_published) and 0 visible.
- Reading the mask state failed. Free Edition's
  `information_schema.column_masks` has only `table_catalog`,
  `table_schema`, `table_name`, `column_name`, `mask_name` and
  `using_columns`. There is no `mask_catalog` or `mask_schema`, so the query
  failed with `UNRESOLVED_COLUMN`. The notebook caught the error and, as
  designed, ran the mask statements without knowing the state. That is how
  the mask went on.

The query now reads `table_catalog` and `mask_name`. The failed run didn't
show whether `mask_name` holds the full three-part name or only the
function's name, so `mask_full_name()` handles both: a bare name is taken
to be in the masked table's catalog and schema, `schema.name` in the table's
catalog, and backticks are removed. A test covers each form.

Outcome of the second run, on commit d513e8a (22/12/2026), after
01 -> 02 -> 03 with the mask on:

- 02_silver ran with the mask on. Overwriting `silver.contracts` neither
  failed nor removed the mask.
- 04 printed `0 statement(s) to run (0 comments and tags, 0 ABN mask)` and
  `ABN mask: on silver.contracts.supplier_abn`. It read the mask state this
  time, and `mask_full_name()` matched whatever form `mask_name` holds, so
  the plan was empty.
- The counts were unchanged: 131 masked, 8060 null, 0 visible.

So on Free Edition, overwriting silver and gold keeps comments, tags and
the column mask, and 04 is a safety net. It stays in the run order in case
a later Databricks version, or another workspace, behaves differently.
02_silver doesn't need to drop the mask before it writes.

What the mask doesn't cover, even when it works:

- `silver.contracts_quarantine` has the same ABNs in `supplier_abn`,
  `raw_supplier_abn` and inside the JSON in `_bronze_row`.
- `bronze.contracts_energy` has them as published.

For analysts the grants are what keeps these out of reach: they have nothing
on bronze or silver. The mask matters for someone who can read silver but
isn't an engineer, which this design doesn't have yet. It's here to show the
mechanism, and to find out whether Free Edition allows it.

While the mask is on, the workspace's only user isn't in `engineers`, so they
see `[masked]` too. Gold doesn't use ABNs (suppliers are matched on name), so
gold is unaffected. To remove it:
`ALTER TABLE workspace.silver.contracts ALTER COLUMN supplier_abn DROP MASK`.

### Why the dashboard compares departments, not years

`dashboards/queries.sql` now holds the four queries the dashboard runs, copied
from it. The P1-C queries charted net spend and supplier concentration over
financial years. Each department's file covers a different period, so a line
over years showed when files were published, not a trend. The dashboard
shows one total per department, and for concentration each department's
main reporting year (the one with the most suppliers). The design, the build
steps and a check value for every query are in `docs/DASHBOARD.md`. Every
check value there matches gold built locally from the four raw files.

Query 4 uses `QUALIFY`, which Databricks SQL has and open source Spark 4.0
doesn't, so the local check skips it. The same query written as a subquery
gave the check values in DASHBOARD.md.

## Job (P1-E)

### Why weekly, on Sunday at 10:00

The sources don't change often. Departments publish contract disclosure
reports a few times a year, and new files are uploaded to the landing volume
by hand. A daily run would rebuild the same tables six days out of seven.
With a weekly run, a file uploaded during the week reaches gold on Sunday.

The run is at 10:00, not early in the morning, so a failure email arrives
at a sensible time, when I'm likely to see it. The time zone is
`Australia/Brisbane`, not UTC, so the schedule reads as local time. Brisbane
has no daylight saving, so the run stays at 10:00 all year.

### Why serverless

Free Edition only offers serverless compute, so there's no cluster to
choose. It suits four short notebooks that run once a week and sit idle in
between. Every task uses Notebook Environment, so no task sets a cluster or an
`environment_key`: a notebook task on serverless uses the environment in the
notebook's own header, the one place it's pinned (see "Why the environment is pinned in
each notebook's header"). The job and the interactive runs use the same
environment.

### Why one retry per task

Serverless runs can fail for reasons that have nothing to do with the code,
such as compute that doesn't start in time. One retry after 5 minutes covers
that. More retries would mostly repeat a real failure, like a file in a new
layout or a reconciliation that doesn't add up, and delay the email that
says so.

A retry is safe because every notebook is safe to run twice. Bronze skips
files it has already loaded, a Delta append either commits or doesn't, and
silver, gold and governance rebuild from what's upstream. Timeouts aren't
retried (`retry_on_timeout: false`): a run that takes 30 minutes on 8,579
rows is stuck, and running it again would be stuck too.

Serverless auto-optimization is off. Left on, Databricks can retry a
failed task by itself, on top of the retry set here. With it off, the job
does exactly what this file and the README say: one retry, then the email.

A run normally takes a few minutes. The 30 minute task timeout and 2 hour
job timeout leave a lot of room while still stopping a run that hangs.

### Why the job runs from GitHub

Each task's source is Git provider: every run checks out `main` from GitHub
and runs the notebooks from there. Only code that went through a pull
request and passed CI reaches `main`, so the scheduled run only uses code
that passed CI. A merged change reaches the next run on its own. With
Workspace as the source, the job would run whatever the Git folder held,
which could be an old pull or a branch checked out for testing.

With a Git source, notebook paths are relative to the repo root and leave
out `.py` (`notebooks/01_bronze`).

### Why the job was made in the UI, not deployed from the bundle

The plan was to deploy `databricks.yml` with the Databricks CLI, but its
install was flagged as untrusted. I didn't install it and created the job
in the Jobs UI instead. `databricks.yml`
still records the same settings, so the job is written down as code and
`tests/test_job.py` can check it. It isn't deployed. A deployed copy next
to the UI job would be a second job, and two jobs can run at the same time
even with a limit of one concurrent run each.

If the job changes in the UI, `databricks.yml` and the README's "How it
runs" table change in the same pull request.

### Why the bundle has no host and no email

`databricks.yml` names no workspace, user or token. The CLI takes the
workspace from the login made with `databricks auth login`, and the failure
email is `${workspace.current_user.userName}`, the person who deploys. Each
reader can deploy it to their own workspace without editing the file, and
the repo holds nothing personal. A test fails if a host, token or email
address appears in the file.

### Why images are stripped chunk by chunk

A PNG is a list of chunks. EXIF lives in `eXIf`, XMP and other text in
`tEXt`, `zTXt` and `iTXt`, and the save time in `tIME`. macOS screenshots
carry several of these. `scripts/image_metadata.py` copies only the chunks
it knows hold pixels or colour information and drops the rest. It never
decodes or re-encodes the image, so there is no quality setting or palette
to get wrong. The pixel data is byte for byte the same, and a test checks
that.

The portfolio site recently had a bug from quality and palette options on
its images. CI also fails on a palette or greyscale PNG in `docs/images`,
and on any file there that isn't a PNG, so a JPEG's EXIF can't get in.
